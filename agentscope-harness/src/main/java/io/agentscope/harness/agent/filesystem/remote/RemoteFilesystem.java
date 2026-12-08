/*
 * Copyright 2024-2026 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.agentscope.harness.agent.filesystem.remote;

import io.agentscope.core.agent.RuntimeContext;
import io.agentscope.harness.agent.filesystem.AbstractFilesystem;
import io.agentscope.harness.agent.filesystem.model.EditResult;
import io.agentscope.harness.agent.filesystem.model.FileData;
import io.agentscope.harness.agent.filesystem.model.FileDownloadResponse;
import io.agentscope.harness.agent.filesystem.model.FileInfo;
import io.agentscope.harness.agent.filesystem.model.FileUploadResponse;
import io.agentscope.harness.agent.filesystem.model.GlobResult;
import io.agentscope.harness.agent.filesystem.model.GrepMatch;
import io.agentscope.harness.agent.filesystem.model.GrepResult;
import io.agentscope.harness.agent.filesystem.model.LsResult;
import io.agentscope.harness.agent.filesystem.model.ReadResult;
import io.agentscope.harness.agent.filesystem.model.WriteResult;
import io.agentscope.harness.agent.filesystem.remote.store.BaseStore;
import io.agentscope.harness.agent.filesystem.remote.store.NamespaceFactory;
import io.agentscope.harness.agent.filesystem.remote.store.StoreItem;
import io.agentscope.harness.agent.filesystem.util.FilesystemUtils;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileSystems;
import java.nio.file.Path;
import java.nio.file.PathMatcher;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;

/**
 * {@link AbstractFilesystem} backed by a {@link BaseStore} (persistent, cross-thread).
 *
 * <p>Files are organized via namespaces and persist across threads/sessions. The namespace can be
 * static (fixed at construction time) or dynamic (resolved at every operation via a {@link
 * NamespaceFactory}).
 *
 * <p>Dynamic namespace example:
 *
 * <pre>{@code
 * RemoteFilesystem fs = new RemoteFilesystem(store,
 *     () -> List.of("sessions", sessionIdSupplier.get(), "filesystem"));
 * }</pre>
 */
public class RemoteFilesystem implements AbstractFilesystem {

    @Override
    public <T> T readSnapshot(Supplier<T> read) {
        return store.readSnapshot(read);
    }

    /** Page size used when walking a key prefix. */
    private static final int LIST_PAGE_SIZE = 1000;

    private final BaseStore store;
    private final NamespaceFactory namespaceFactory;

    /**
     * Creates a RemoteFilesystem with a {@link NamespaceFactory} that is called on every operation,
     * allowing the namespace to vary based on runtime context.
     *
     * @param store the store to use for persistence
     * @param namespaceFactory factory that returns the namespace tuple per operation
     */
    public RemoteFilesystem(BaseStore store, NamespaceFactory namespaceFactory) {
        if (store == null) {
            throw new IllegalArgumentException("store must not be null");
        }
        if (namespaceFactory == null) {
            throw new IllegalArgumentException("namespaceFactory must not be null");
        }
        this.store = store;
        this.namespaceFactory = namespaceFactory;
    }

    /**
     * Creates a RemoteFilesystem with a fixed namespace.
     *
     * @param store the store to use for persistence
     * @param namespace the namespace tuple for organizing files
     */
    public RemoteFilesystem(BaseStore store, List<String> namespace) {
        this(store, toFactory(namespace));
    }

    /**
     * Creates a RemoteFilesystem with a default "filesystem" namespace.
     *
     * @param store the store to use for persistence
     */
    public RemoteFilesystem(BaseStore store) {
        this(store, List.of("filesystem"));
    }

    private static NamespaceFactory toFactory(List<String> namespace) {
        if (namespace == null || namespace.isEmpty()) {
            throw new IllegalArgumentException("namespace must not be empty");
        }
        List<String> frozen = List.copyOf(namespace);
        return rc -> frozen;
    }

    @Override
    public io.agentscope.core.journal.AtomicJournalStorage journalStorage(RuntimeContext rc) {
        return new io.agentscope.harness.agent.journal.StoreJournalStorage(store, getNamespace(rc));
    }

    /** Whether this backend supports compare-and-swap file updates across nodes. */
    public boolean supportsAtomicUpdates() {
        return store.supportsAtomicJournalStorage();
    }

    /**
     * Registers routing metadata for host-side task maintenance. The registry is a separate
     * store namespace, never a file visible to agent filesystem tools. Each resolved scope has
     * its own key so concurrent registrations do not overwrite a shared list.
     */
    public void registerTaskScope(RuntimeContext rc, String agentId) {
        List<String> namespace = getNamespace(rc);
        if (namespace.equals(getNamespace(RuntimeContext.empty()))) {
            return;
        }
        String key = scopeKey(namespace);
        store.put(
                taskScopeNamespace(agentId),
                key,
                Map.of(
                        "namespace",
                        List.copyOf(namespace),
                        "userId",
                        rc.getUserId() == null ? "" : rc.getUserId(),
                        "sessionId",
                        rc.getSessionId() == null ? "" : rc.getSessionId()));
    }

    /**
     * Returns registered contexts for trusted task maintenance, including the default context.
     * This does not change the namespace used by ordinary filesystem operations.
     */
    public List<RuntimeContext> taskMaintenanceContexts(String agentId) {
        List<RuntimeContext> contexts = new ArrayList<>();
        contexts.add(RuntimeContext.empty());
        final int pageSize = 64;
        for (int offset = 0; ; offset += pageSize) {
            List<StoreItem> page = store.search(taskScopeNamespace(agentId), pageSize, offset);
            for (StoreItem item : page) {
                Map<String, Object> value = item.value();
                RuntimeContext rc =
                        RuntimeContext.builder()
                                .userId((String) value.get("userId"))
                                .sessionId((String) value.get("sessionId"))
                                .build();
                // Ignore entries from incompatible namespace factories/configurations.
                if (getNamespace(rc).equals(value.get("namespace"))) {
                    contexts.add(rc);
                }
            }
            if (page.size() < pageSize) {
                return contexts;
            }
        }
    }

    private List<String> taskScopeNamespace(String agentId) {
        return List.of(
                "harness", "task-scopes", scopeKey(getNamespace(RuntimeContext.empty())), agentId);
    }

    private static String scopeKey(List<String> namespace) {
        return namespace.stream()
                .map(
                        segment ->
                                Base64.getUrlEncoder()
                                        .withoutPadding()
                                        .encodeToString(segment.getBytes(StandardCharsets.UTF_8)))
                .collect(java.util.stream.Collectors.joining("."));
    }

    /**
     * Returns the effective storage namespace for this call as an immutable snapshot.
     *
     * @param rc call identity; null is treated as an empty context
     * @return the namespace used for remote file operations
     */
    public List<String> storageNamespace(RuntimeContext rc) {
        return List.copyOf(getNamespace(rc != null ? rc : RuntimeContext.empty()));
    }

    private List<String> getNamespace(RuntimeContext rc) {
        List<String> ns = namespaceFactory.getNamespace(rc);
        if (ns == null || ns.isEmpty()) {
            throw new IllegalStateException("NamespaceFactory returned null or empty namespace");
        }
        return ns;
    }

    @Override
    public LsResult ls(RuntimeContext runtimeContext, String path) {
        String normalizedPath = normalizePath(path);
        List<FileInfo> infos = new ArrayList<>();
        Set<String> subdirs = new LinkedHashSet<>();
        List<String> files = new ArrayList<>();
        for (String key : listAllKeys(runtimeContext, normalizedPath)) {
            if (!matchesPathPrefix(key, normalizedPath)) {
                continue;
            }
            String relative = relativeTo(key, normalizedPath);
            if (relative == null || relative.isEmpty()) {
                continue;
            }
            int slash = relative.indexOf('/');
            if (slash >= 0) {
                subdirs.add(childPath(normalizedPath, relative.substring(0, slash)) + "/");
            } else {
                files.add(key);
            }
        }
        for (StoreItem item : store.getMany(getNamespace(runtimeContext), files)) {
            infos.add(fileInfoOf(item));
        }

        for (String subdir : subdirs) {
            infos.add(FileInfo.ofDir(subdir, ""));
        }
        infos.sort(Comparator.comparing(FileInfo::path));
        return LsResult.success(infos);
    }

    @Override
    public ReadResult read(RuntimeContext runtimeContext, String filePath, int offset, int limit) {
        StoreItem item = store.get(getNamespace(runtimeContext), filePath);
        if (item == null) {
            return ReadResult.fail("File '" + filePath + "' not found");
        }

        FileData fileData = convertItemToFileData(item);
        if (fileData == null) {
            return ReadResult.fail("Invalid file data for '" + filePath + "'");
        }

        if (!"text".equals(FilesystemUtils.getFileType(filePath))) {
            return ReadResult.success(fileData);
        }

        String content = fileData.content();
        if (content == null || content.isBlank()) {
            return ReadResult.success(fileData);
        }

        String[] lines = content.split("\n", -1);
        int startIdx = Math.max(0, offset);
        int endIdx = limit > 0 ? Math.min(startIdx + limit, lines.length) : lines.length;

        if (startIdx >= lines.length) {
            return ReadResult.fail(
                    "Line offset " + offset + " exceeds file length (" + lines.length + " lines)");
        }

        StringBuilder sb = new StringBuilder();
        for (int i = startIdx; i < endIdx; i++) {
            if (i > startIdx) {
                sb.append('\n');
            }
            sb.append(lines[i]);
        }

        return ReadResult.success(
                new FileData(
                        sb.toString(),
                        fileData.encoding(),
                        fileData.createdAt(),
                        fileData.modifiedAt()));
    }

    @Override
    public WriteResult write(RuntimeContext runtimeContext, String filePath, String content) {
        List<String> ns = getNamespace(runtimeContext);
        FileData fileData = FileData.create(content);
        // CAS create-if-absent: atomic under concurrent writers across nodes.
        boolean written = store.putIfVersion(ns, filePath, fileDataToStoreValue(fileData), 0L);
        if (!written) {
            return WriteResult.alreadyExists(filePath);
        }
        return WriteResult.ok(filePath);
    }

    /** Maximum CAS retry attempts for {@link #edit} under concurrent writers. */
    static final int EDIT_MAX_RETRIES = 5;

    @Override
    public EditResult edit(
            RuntimeContext runtimeContext,
            String filePath,
            String oldString,
            String newString,
            boolean replaceAll) {
        EditResult invalid = FilesystemUtils.validateEditArguments(oldString, newString);
        if (invalid != null) {
            return invalid;
        }

        List<String> ns = getNamespace(runtimeContext);
        // Bounded CAS retry loop: re-read the current version on each attempt and retry on
        // version mismatch. After EDIT_MAX_RETRIES failed CAS attempts we surface a conflict
        // error rather than spinning indefinitely.
        for (int attempt = 0; attempt < EDIT_MAX_RETRIES; attempt++) {
            String key = filePath;
            StoreItem item = store.get(ns, key);
            if (item == null) {
                return EditResult.fail("Error: File '" + filePath + "' not found");
            }

            FileData fileData = convertItemToFileData(item);
            if (fileData == null) {
                return EditResult.fail("Error: Invalid file data");
            }

            String content = fileData.content() != null ? fileData.content() : "";
            FilesystemUtils.ReplacementResult result =
                    FilesystemUtils.stringReplacement(content, oldString, newString, replaceAll);

            if (!result.isSuccess()) {
                return EditResult.fail(result.error());
            }

            String newContent = result.content();
            int occurrences = result.occurrences();

            FileData updated = fileData.withContent(newContent);
            boolean ok = store.putIfVersion(ns, key, fileDataToStoreValue(updated), item.version());
            if (ok) {
                return EditResult.ok(filePath, occurrences);
            }
            // Version mismatch — another writer raced us. Re-read and retry.
        }
        return EditResult.fail(
                "Edit conflict on '"
                        + filePath
                        + "' after "
                        + EDIT_MAX_RETRIES
                        + " retries. Another writer is concurrently modifying this file.");
    }

    @Override
    public GrepResult grep(
            RuntimeContext runtimeContext, String pattern, String path, String glob) {
        String normalizedPath = normalizePath(path);

        PathMatcher globMatcher = null;
        PathMatcher directGlobMatcher = null;
        if (glob != null && !glob.isBlank()) {
            globMatcher = FileSystems.getDefault().getPathMatcher("glob:" + glob);
            // "**/" needs a separator to match, so a recursive glob never sees the top level;
            // the second matcher covers those files.
            String direct = glob.startsWith("**/") ? glob.substring(3) : glob;
            directGlobMatcher = FileSystems.getDefault().getPathMatcher("glob:" + direct);
        }

        // A path may name a file, a directory, or both; `path` is documented as
        // "directory or file", so the exact key is a candidate even when the prefix scan
        // already found children.
        Set<String> keys = new LinkedHashSet<>(listAllKeys(runtimeContext, normalizedPath));
        String exactKey = existingKeyAt(runtimeContext, normalizedPath);
        if (exactKey != null) {
            keys.add(exactKey);
        }

        List<String> candidates = new ArrayList<>();
        for (String key : keys) {
            if (!matchesPathPrefix(key, normalizedPath)) {
                continue;
            }
            if (globMatcher != null) {
                String fileName = key.contains("/") ? key.substring(key.lastIndexOf('/') + 1) : key;
                if (!globMatcher.matches(java.nio.file.Path.of(fileName))
                        && !directGlobMatcher.matches(java.nio.file.Path.of(fileName))) {
                    continue;
                }
            }
            candidates.add(key);
        }

        List<GrepMatch> matches = new ArrayList<>();
        for (StoreItem item : store.getMany(getNamespace(runtimeContext), candidates)) {
            FileData fd = convertItemToFileData(item);
            if (fd == null || fd.content() == null) {
                continue;
            }
            String[] lines = fd.content().split("\n", -1);
            for (int i = 0; i < lines.length; i++) {
                if (lines[i].contains(pattern)) {
                    matches.add(new GrepMatch(item.key(), i + 1, lines[i]));
                }
            }
        }
        return GrepResult.success(matches);
    }

    @Override
    public GlobResult glob(RuntimeContext runtimeContext, String pattern, String path) {
        String normalizedPath = normalizePath(path);
        String effectivePattern = pattern.startsWith("/") ? pattern.substring(1) : pattern;

        PathMatcher matcher =
                FileSystems.getDefault()
                        .getPathMatcher(
                                "glob:"
                                        + (effectivePattern.startsWith("**")
                                                ? effectivePattern
                                                : "**/" + effectivePattern));
        // Java NIO requires a path separator for patterns that start with "**/", so the
        // recursive matcher does not match files located directly in the search root. Strip the
        // recursive prefix for a second matcher that covers those root-level files.
        String directPattern;
        if (effectivePattern.startsWith("**/")) {
            directPattern = effectivePattern.substring(3);
        } else if (effectivePattern.equals("**")) {
            directPattern = "*";
        } else {
            directPattern = effectivePattern;
        }
        PathMatcher directMatcher =
                FileSystems.getDefault().getPathMatcher("glob:" + directPattern);

        List<String> matched = new ArrayList<>();
        for (String key : listAllKeys(runtimeContext, normalizedPath)) {
            if (!matchesPathPrefix(key, normalizedPath)) {
                continue;
            }
            String relativePath = relativeTo(key, normalizedPath);
            if (relativePath == null || relativePath.isEmpty()) {
                continue;
            }
            if (matcher.matches(Path.of(relativePath))
                    || directMatcher.matches(Path.of(relativePath))) {
                matched.add(key);
            }
        }
        List<FileInfo> results = new ArrayList<>();
        for (StoreItem item : store.getMany(getNamespace(runtimeContext), matched)) {
            results.add(fileInfoOf(item));
        }
        results.sort(Comparator.comparing(FileInfo::path));
        return GlobResult.success(results);
    }

    @Override
    public List<FileUploadResponse> uploadFiles(
            RuntimeContext runtimeContext, List<Map.Entry<String, byte[]>> files) {
        List<String> ns = getNamespace(runtimeContext);
        List<FileUploadResponse> responses = new ArrayList<>();
        for (Map.Entry<String, byte[]> entry : files) {
            String filePath = entry.getKey();
            byte[] content = entry.getValue();

            String contentStr;
            String encoding;
            try {
                contentStr = FilesystemUtils.decodeUtf8Strict(content);
                encoding = "utf-8";
            } catch (CharacterCodingException e) {
                contentStr = Base64.getEncoder().encodeToString(content);
                encoding = "base64";
            }

            FileData fileData = FileData.create(contentStr, encoding);
            // Last-write-wins: uploadFiles is the snapshot-push API (session mirror, audit-log
            // rotation, WorkspaceManager.writeUtf8WorkspaceRelative). Callers needing
            // create-if-absent semantics should use {@link #write} instead, which preserves
            // CAS-create-if-absent for the tool-surface write path.
            store.put(ns, filePath, fileDataToStoreValue(fileData));
            responses.add(FileUploadResponse.success(filePath));
        }
        return responses;
    }

    @Override
    public List<FileDownloadResponse> downloadFiles(
            RuntimeContext runtimeContext, List<String> paths) {
        List<String> ns = getNamespace(runtimeContext);
        List<FileDownloadResponse> responses = new ArrayList<>();
        for (String filePath : paths) {
            StoreItem item = store.get(ns, filePath);
            if (item == null) {
                responses.add(FileDownloadResponse.fail(filePath, "file_not_found"));
                continue;
            }

            FileData fd = convertItemToFileData(item);
            if (fd == null || fd.content() == null) {
                responses.add(FileDownloadResponse.fail(filePath, "invalid file data"));
                continue;
            }

            byte[] contentBytes;
            if ("base64".equals(fd.encoding())) {
                contentBytes = Base64.getMimeDecoder().decode(fd.content());
            } else {
                contentBytes = fd.content().getBytes(StandardCharsets.UTF_8);
            }
            responses.add(FileDownloadResponse.success(filePath, contentBytes));
        }
        return responses;
    }

    @Override
    public boolean exists(RuntimeContext runtimeContext, String path) {
        if (path == null || path.isBlank()) {
            return false;
        }
        String normalized = normalizePath(path);

        List<String> ns = getNamespace(runtimeContext);
        if (store.get(ns, normalized) != null) {
            return true;
        }
        // The same file may be stored under the other key shape; a store that normalizes shapes
        // resolves both, so there is nothing else to try.
        if (!"/".equals(normalized)
                && !store.normalizesKeys()
                && store.get(ns, normalized.substring(1)) != null) {
            return true;
        }
        // Directory-like: any key under this prefix makes the path exist. One key is enough.
        // The root has no parent, so its prefix is the empty one, which covers both key shapes.
        String directoryPrefix = "/".equals(normalized) ? "/" : normalized + "/";
        for (String variant : prefixVariants(directoryPrefix)) {
            if (!store.listKeys(ns, variant, 1, 0).isEmpty()) {
                return true;
            }
        }
        return false;
    }

    @Override
    public WriteResult delete(RuntimeContext runtimeContext, String path) {
        AbstractFilesystem.validatePath(path);
        List<String> ns = getNamespace(runtimeContext);
        for (String key : keysAtOrUnder(runtimeContext, normalizePath(path))) {
            store.delete(ns, key);
        }
        // idempotent — not found is still success
        return WriteResult.ok(path);
    }

    @Override
    public WriteResult move(RuntimeContext runtimeContext, String fromPath, String toPath) {
        AbstractFilesystem.validatePath(fromPath);
        AbstractFilesystem.validatePath(toPath);
        List<String> ns = getNamespace(runtimeContext);
        String normFrom = normalizePath(fromPath);
        String normTo = normalizePath(toPath);
        List<StoreItem> items = store.getMany(ns, keysAtOrUnder(runtimeContext, normFrom));
        if (items.isEmpty()) {
            return WriteResult.fail("Source does not exist: " + fromPath);
        }
        for (StoreItem item : items) {
            String key = item.key();
            String canonical = key.startsWith("/") ? key : "/" + key;
            String suffix =
                    "/".equals(normFrom) ? canonical : canonical.substring(normFrom.length());
            // Moving a subtree to the root must not join into "//child".
            String target = "/".equals(normTo) && !suffix.isEmpty() ? suffix : normTo + suffix;
            store.put(ns, target, item.value());
            store.delete(ns, key);
        }
        return WriteResult.ok(toPath);
    }

    // ==================== Internal helpers ====================

    /**
     * Keys that name {@code normalizedPath} itself or anything beneath it, in both stored key
     * shapes. The root is only deleted as a file: removing "/" never removes the namespace.
     */
    private List<String> keysAtOrUnder(RuntimeContext runtimeContext, String normalizedPath) {
        Set<String> keys = new LinkedHashSet<>();
        keys.add(normalizedPath);
        if ("/".equals(normalizedPath)) {
            return new ArrayList<>(keys);
        }
        if (!store.normalizesKeys()) {
            keys.add(normalizedPath.substring(1));
        }
        List<String> ns = getNamespace(runtimeContext);
        for (String variant : prefixVariants(normalizedPath + "/")) {
            keys.addAll(keysUnderPrefix(ns, variant));
        }
        return new ArrayList<>(keys);
    }

    private List<String> keysUnderPrefix(List<String> namespace, String prefix) {
        List<String> keys = new ArrayList<>();
        for (int offset = 0; ; offset += LIST_PAGE_SIZE) {
            List<String> page = store.listKeys(namespace, prefix, LIST_PAGE_SIZE, offset);
            keys.addAll(page);
            if (page.size() < LIST_PAGE_SIZE) {
                return keys;
            }
        }
    }

    private static FileInfo fileInfoOf(StoreItem item) {
        FileData data = convertItemToFileData(item);
        int size = data != null && data.content() != null ? data.content().length() : 0;
        String modifiedAt = data != null && data.modifiedAt() != null ? data.modifiedAt() : "";
        return FileInfo.ofFile(item.key(), size, modifiedAt);
    }

    private static FileData convertItemToFileData(StoreItem item) {
        if (item == null || item.value() == null) {
            return null;
        }
        Map<String, Object> value = item.value();
        Object contentObj = value.get("content");
        if (contentObj == null) {
            return null;
        }

        String content;
        if (contentObj instanceof List<?> list) {
            StringBuilder sb = new StringBuilder();
            for (int i = 0; i < list.size(); i++) {
                if (i > 0) {
                    sb.append('\n');
                }
                sb.append(list.get(i));
            }
            content = sb.toString();
        } else if (contentObj instanceof String s) {
            content = s;
        } else {
            return null;
        }

        String encoding =
                value.containsKey("encoding") ? String.valueOf(value.get("encoding")) : "utf-8";
        String createdAt =
                value.containsKey("created_at") ? String.valueOf(value.get("created_at")) : null;
        String modifiedAt =
                value.containsKey("modified_at") ? String.valueOf(value.get("modified_at")) : null;

        return new FileData(content, encoding, createdAt, modifiedAt);
    }

    private static Map<String, Object> fileDataToStoreValue(FileData fd) {
        Map<String, Object> result = new HashMap<>();
        result.put("content", fd.content());
        result.put("encoding", fd.encoding());
        if (fd.createdAt() != null) {
            result.put("created_at", fd.createdAt());
        }
        if (fd.modifiedAt() != null) {
            result.put("modified_at", fd.modifiedAt());
        }
        return result;
    }

    /**
     * Lists every key under a directory, sorted.
     *
     * <p>Two prefixes are queried when the store keeps keys verbatim: {@code WorkspaceManager}
     * writes workspace-relative keys while {@code RemoteFilesystem.write} writes them with a
     * leading slash, and both shapes exist in deployed stores.
     */
    private List<String> listAllKeys(RuntimeContext runtimeContext, String normalizedPath) {
        String prefix = "/".equals(normalizedPath) ? "/" : normalizedPath + "/";
        List<String> ns = getNamespace(runtimeContext);
        Set<String> keys = new LinkedHashSet<>();
        for (String variant : prefixVariants(prefix)) {
            keys.addAll(keysUnderPrefix(ns, variant));
        }
        List<String> ordered = new ArrayList<>(keys);
        ordered.sort(Comparator.naturalOrder());
        return ordered;
    }

    /**
     * The stored key for a path that may itself be a file, or {@code null} when nothing lives
     * there. Only consulted when a prefix scan found nothing, so a directory does not pay for it.
     */
    private String existingKeyAt(RuntimeContext runtimeContext, String normalizedPath) {
        if ("/".equals(normalizedPath)) {
            return null;
        }
        List<String> ns = getNamespace(runtimeContext);
        StoreItem item = store.get(ns, normalizedPath);
        if (item == null && !store.normalizesKeys()) {
            item = store.get(ns, normalizedPath.substring(1));
        }
        return item == null ? null : item.key();
    }

    /**
     * Prefixes that name the same place. A store that normalizes key shape has one shape only; at
     * the root the empty prefix covers both shapes in one scan.
     */
    private List<String> prefixVariants(String prefix) {
        if ("/".equals(prefix)) {
            return List.of("");
        }
        if (store.normalizesKeys()) {
            return List.of(prefix.substring(1));
        }
        return List.of(prefix, prefix.substring(1));
    }

    /** Both stored key shapes for a prefix: with and without the leading slash. */
    private static String childPath(String parent, String name) {
        return "/".equals(parent) ? "/" + name : parent + "/" + name;
    }

    private static String normalizePath(String path) {
        if (path == null || path.isBlank()) {
            return "/";
        }
        String normalized = path.startsWith("/") ? path : "/" + path;
        if (!"/".equals(normalized) && normalized.endsWith("/")) {
            normalized = normalized.substring(0, normalized.length() - 1);
        }
        return normalized;
    }

    private static boolean matchesPathPrefix(String key, String normalizedPath) {
        if ("/".equals(normalizedPath)) {
            return true;
        }
        String relative =
                normalizedPath.startsWith("/") ? normalizedPath.substring(1) : normalizedPath;
        return key.equals(normalizedPath)
                || key.startsWith(normalizedPath + "/")
                || key.equals(relative)
                || key.startsWith(relative + "/");
    }

    /**
     * Path of {@code key} relative to a directory, or {@code null} when the key is not inside it.
     * Accepts both stored shapes: keys with and without the leading slash.
     */
    private static String relativeTo(String key, String normalizedPath) {
        if ("/".equals(normalizedPath)) {
            return key.startsWith("/") ? key.substring(1) : key;
        }
        String relative =
                normalizedPath.startsWith("/") ? normalizedPath.substring(1) : normalizedPath;
        for (String base : List.of(normalizedPath, relative)) {
            if (key.startsWith(base + "/")) {
                return key.substring(base.length() + 1);
            }
        }
        return null;
    }
}
