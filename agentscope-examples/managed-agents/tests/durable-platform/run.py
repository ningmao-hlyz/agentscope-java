#!/usr/bin/env python3
# Copyright 2024-2026 the original author or authors.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Isolated test PostgreSQL and RocketMQ only; never point this fixture at production.
import argparse, sys, tempfile, psycopg, base64, hashlib, hmac, json, os, pathlib, socket, subprocess, threading, time, urllib.request, urllib.error, uuid
from contextlib import ExitStack
from functools import partial
from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
from workspace_files import WorkspaceFiles

parser = argparse.ArgumentParser(description='Run the Managed Durable platform process fixture.')
parser.add_argument('--workspace-files', action='store_true', help='exercise workspace tools across two Agent Service JVMs')
workspace = WorkspaceFiles() if parser.parse_args().workspace_files else None
ROOT=pathlib.Path(__file__).resolve().parents[3]
RUN=pathlib.Path(tempfile.mkdtemp(prefix='managed-durable-process-'))
schema='managed_test_'+uuid.uuid4().hex
dsn=os.environ['DURABLE_TEST_PG_DSN']
pg=psycopg.conninfo.conninfo_to_dict(dsn)
with psycopg.connect(dsn,autocommit=True) as conn:conn.execute(psycopg.sql.SQL('CREATE SCHEMA {}').format(psycopg.sql.Identifier(schema)))
with ExitStack() as sockets:
 ports = [sockets.enter_context(socket.socket()) for _ in range(6)]
 for sock in ports: sock.bind(('127.0.0.1', 0))
 service, internal, hands, fixture, standby, standby_internal = [s.getsockname()[1] for s in ports]
actor={'user':'owner','key_hash':'','internal':False}
policy={'tenant':'tenant','namespace':'default','scope_id':'a'*64,'enabled':True,'revision_policy':True,'valid_until':int(time.time()*1000)+600000,'humans':{'owner':['read','invoke','approve','cancel','interact']}}
resolved={'session':{'ownerId':'owner','agentVersion':1,'environmentId':'local-fixture'},'agentSnapshot':{'name':'process-fixture','model':'fixture','system':'private fixture prompt','maxIters':6},'definitionFiles':{'skills/fixture/SKILL.md':'---\nname: fixture\ndescription: Integration fixture\n---\nTest skill.'},'environment':{'type':'local','config':{}}}
counts={'primary':0,'auxiliary':0,'cancellation':0}
cancelling=threading.Event()
cancelled=threading.Event()
class Fixture(BaseHTTPRequestHandler):
 def log_message(self,*args): pass
 def do_GET(self):
  path = urllib.parse.urlsplit(self.path).path
  if path == '/api/internal/agent-revisions/models':
   return self.reply({'revision': 1, 'defaultAlias': 'fixture', 'providers': [], 'models': []})
  if path == '/api/internal/agent-revisions/heads': return self.reply([])
  if path == '/api/internal/agent-revisions/policies/' + policy['scope_id']: return self.reply(policy)
  self.send_error(404)
 def reply(self,body):
  b=json.dumps(body).encode();self.send_response(200);self.send_header('Content-Type','application/json');self.send_header('Content-Length',str(len(b)));self.end_headers();self.wfile.write(b)
 def do_POST(self):
  body=json.loads(self.rfile.read(int(self.headers.get('Content-Length',0))))
  if self.path == '/api/internal/session-account': return self.reply({'user': body['userId'], 'version': 1})
  if self.path == '/api/internal/agent-revisions/resolve':
   agent = body['agent']
   snapshot = dict(resolved['agentSnapshot'])
   if workspace: snapshot.update(workspace.definition(agent))
   view = {'agentId': agent, 'agentVersion': 1}
   return self.reply({'principal': 'platform-user:owner', 'policy': policy, 'view': view,
                      'resolved': {**resolved, 'session': {**resolved['session'], **view}, 'agentSnapshot': snapshot}})
  if not self.path.endswith('/chat/completions'): return self.send_error(404)
  primary=any(t.get('function',{}).get('name')=='execute' for t in body.get('tools',[]))
  if primary and cancelling.is_set():
   counts['cancellation']+=1
   cancelled.wait(30)
   return
  counts['primary' if primary else 'auxiliary']+=1
  if primary and workspace:
   delta = workspace.completion(body, self.headers['Authorization'])
   finish = 'tool_calls' if 'tool_calls' in delta else 'stop'
  elif primary and not any(m.get('role')=='tool' for m in body.get('messages',[])):
   delta={'role':'assistant','tool_calls':[{'index':0,'id':'fixture-call','type':'function','function':{'name':'execute','arguments':json.dumps({'command':'printf executed >> durable-once.txt; sleep 5; printf done','timeout_seconds':10})}}]};finish='tool_calls'
  else:delta={'role':'assistant','content':'fixture finished' if primary else 'NO_REPLY'};finish='stop'
  self.send_response(200);self.send_header('Content-Type','text/event-stream');self.end_headers()
  for d,f in [(delta,None),({},finish)]:
   chunk={'id':'fixture-'+str(sum(counts.values())),'object':'chat.completion.chunk','created':int(time.time()),'model':'fixture','choices':[{'index':0,'delta':d,'finish_reason':f}]}
   self.wfile.write(('data: '+json.dumps(chunk)+'\n\n').encode())
  self.wfile.write(b'data: [DONE]\n\n');self.wfile.flush()
server=ThreadingHTTPServer(('127.0.0.1',fixture),Fixture);threading.Thread(target=server.serve_forever,daemon=True).start()
secret='fixture-jwt-secret-of-at-least-thirty-two-bytes'
def b64(x):return base64.urlsafe_b64encode(x).decode().rstrip('=')
def jwt(user):
 unsigned=b64(json.dumps({'alg':'HS256','typ':'JWT'}).encode())+'.'+b64(json.dumps({'sub':user,'exp':int(time.time())+600}).encode())
 return unsigned+'.'+b64(hmac.new(secret.encode(),unsigned.encode(),hashlib.sha256).digest())
token=jwt('owner')
base=os.environ.copy();base.update({'MANAGED_DURABLE_JDBC_URL':f"jdbc:postgresql://{pg.get('host','localhost')}:{pg.get('port','5432')}/{pg.get('dbname','postgres')}?currentSchema={schema}",'MANAGED_DURABLE_JDBC_USER':pg.get('user','postgres'),'MANAGED_DURABLE_JDBC_PASSWORD':pg.get('password',''),'MANAGED_DURABLE_INITIALIZE_SCHEMA':'true','MANAGED_DURABLE_MQ_ENDPOINT':os.environ['DURABLE_TEST_MQ_ENDPOINT'],'MANAGED_DURABLE_MQ_NAMESPACE':os.getenv('DURABLE_TEST_MQ_NAMESPACE','managed-local'),'MANAGED_AGENTS_VAULT_MASTER_KEY':'fixture-secret-of-at-least-thirty-two-bytes','MANAGED_AGENTS_JWT_SECRET':secret,'MANAGED_AGENTS_INTERNAL_TOKEN':'fixture-control','MANAGED_AGENTS_HANDS_TOKEN':'fixture-hands','MANAGED_DURABLE_SERVICE_URL':f'http://127.0.0.1:{internal}/internal/durable/','MANAGED_DURABLE_INTERNAL_PORT':str(internal),'MANAGED_AGENTS_CONTROL_PLANE_URL':f'http://127.0.0.1:{fixture}','MANAGED_MODEL_FIXTURE':'fixture-key','MANAGED_DURABLE_MODEL_BINDINGS':json.dumps({'fixture':{'provider':'openai','id':'fixture','api':'openai-completions','credentialEnv':'MANAGED_MODEL_FIXTURE','baseUrl':f'http://127.0.0.1:{fixture}/v1'}}),'MANAGED_DURABLE_LOCAL_SANDBOX_ENABLED':'true','MANAGED_DURABLE_LOCAL_SANDBOX_DIRECTORY':str(RUN/'sandboxes'),'MANAGED_DURABLE_BRAIN_PARALLELISM':'1','MANAGED_DURABLE_HANDS_PARALLELISM':'1'})
processes=[]
def start(role,p,*,replica=None,internal_port=internal):
 jar=ROOT/'managed-agents'/role/'target'/f'managed-agents-{role}-2.1.0-SNAPSHOT-exec.jar'
 env=base.copy();env['MANAGED_AGENTS_PORT']=str(p)
 env['MANAGED_DURABLE_INTERNAL_PORT']=str(internal_port)
 env['MANAGED_DURABLE_SERVICE_URL']=f'http://127.0.0.1:{internal_port}/internal/durable/'
 cwd = None
 java = ['java', '-Xmx384m']
 if replica:
  env['MANAGED_DURABLE_OBJECTS']='database'
  env['MANAGED_MODEL_FIXTURE']='fixture-key-'+replica
  cwd=RUN/replica
  cwd.mkdir(mode=0o555)
  home=RUN/(replica+'-home')
  home.mkdir()
  java.append('-Duser.home='+str(home))
 with open(RUN/(role+'-'+str(len(processes))+'.log'),'w') as log:
  proc=subprocess.Popen([*java,'-jar',str(jar)],cwd=cwd,env=env,stdout=log,stderr=subprocess.STDOUT)
 processes.append(proc)
 for _ in range(180):
  if proc.poll() is not None: raise RuntimeError(f'{role} exited; log={log.name}')
  try:
   with urllib.request.urlopen(f'http://127.0.0.1:{p}/actuator/health',timeout=1) as r:
    if r.status==200:return proc
  except (OSError,urllib.error.URLError):pass
  time.sleep(.5)
 raise RuntimeError('startup timeout '+role)
def call(path,body=None,*,endpoint=service,bearer=token):
 req=urllib.request.Request(f'http://127.0.0.1:{endpoint}'+path,data=None if body is None else json.dumps(body).encode(),headers={'Content-Type':'application/json','Authorization':'Bearer '+bearer,'Idempotency-Key':'fixture-'+hashlib.sha256((path+json.dumps(body)).encode()).hexdigest()})
 try:
  with urllib.request.urlopen(req,timeout=10) as r:return json.load(r)
 except urllib.error.HTTPError as e:raise RuntimeError(str(e)+' '+e.read().decode())
def run_default():
 svc=start('agent-service',service)
 id=call('/v1/sessions',{'agent':'fixture'})['id']
 def command(op,payload):return call('/v1/sessions/'+id+'/requests',{'operation':op,'payload':payload})
 try:
  call('/v1/sessions/'+id+'/events?cursor=not-a-durable-cursor')
  raise AssertionError('Invalid cursor was accepted')
 except RuntimeError as error:
  assert 'HTTP Error 400' in str(error) and 'INVALID' in str(error),str(error)
 receipt=command('submit',{'input':'Run the execute tool once, then answer.','maxModelCalls':10});run=receipt['runId'];assert command('submit',{'input':'Run the execute tool once, then answer.','maxModelCalls':10})==receipt
 wp=start('tool-worker',hands)
 for _ in range(300):
  files=list((RUN/'sandboxes').glob('*/durable-once.txt'))
  if files: break
  time.sleep(.2)
 else: raise RuntimeError('hands did not execute')
 # A provider side effect proves Hands received the durable dispatch. Kill Agent Service before
 # the delayed provider result, then drain and replace Hands before resuming Agent Service.
 svc.kill();svc.wait(10)
 wp.terminate();wp.wait(40)
 wp=start('tool-worker',hands)
 svc=start('agent-service',service)
 for _ in range(180):
  result=command('run',{'runId':run})
  if result['status'] in ['SUCCEEDED','FAILED','CANCELLED']:break
  time.sleep(.2)
 assert result['status']=='SUCCEEDED',result
 assert files[0].read_text()=='executed',files[0].read_text()
 assert counts['primary']==2,counts
 snapshot=call('/v1/sessions/'+id)['snapshot'];assert 'private fixture prompt' not in json.dumps(snapshot)
 page=call('/v1/sessions/'+id+'/events?limit=1000');assert page['events'] and page['cursor']
 after=call('/v1/sessions/'+id+'/events?cursor='+urllib.parse.quote(page['cursor'])+'&limit=1000');assert not after['events']
 # Public immutable resources, checkpoint restore/fork and lifecycle are exercised against the packaged service.
 file=command('file.put',{'name':'result.bin','mediaType':'application/octet-stream','base64':base64.b64encode(bytes([0,255,1,42])).decode()})
 assert command('file.put',{'name':'result.bin','mediaType':'application/octet-stream','base64':base64.b64encode(bytes([0,255,1,42])).decode()})==file
 assert base64.b64decode(command('file.content',{'id':file['id']})['base64'])==bytes([0,255,1,42])
 artifact=command('artifact.publish',{'fileId':file['id']});assert command('artifact.get',{'id':artifact['id']})['fileId']==file['id']
 command('artifact.delete',{'id':artifact['id']})
 budget=command('budget',{});command('budget.set',{'maxModelCalls':7,'expectedRevision':budget['revision']});assert command('budget',{})['maxModelCalls']==7
 checkpoints=command('checkpoints',{'limit':1000});assert checkpoints
 position=int(checkpoints[-1]['position'])
 fork=command('fork',{'position':position});assert fork['id']!=id
 command('restore',{'position':position,'expectedPosition':position})
 # A cancellation can now race with inference. Hold the fixture response until the Go client cancels.
 cancelling.set()
 origin={'version':1,'tenant':'tenant','namespace':'default','sessionId':id,'commandId':'go-submit','traceId':'go-fixture','actor':actor,'permissionExpiresAt':int(time.time()*1000)+120000}
 env=os.environ.copy();env.update({'MANAGED_AGENTS_AGENT_SERVICE_TEST_URL':f'http://127.0.0.1:{service}','MANAGED_AGENTS_AGENT_SERVICE_TEST_CONTEXT':json.dumps(origin),'MANAGED_AGENTS_AGENT_SERVICE_TEST_TOKEN':'fixture-control'})
 with open(RUN/'go-client.log','w') as log:
  subprocess.run(['go','test','-p','2','./internal/product','-run','^TestManagedRuntimeLiveAgentService$','-count=1','-v'],cwd=ROOT/'managed-agents/control-plane',env=env,stdout=log,stderr=subprocess.STDOUT,check=True,timeout=120)
 cancelled.set()
 sdk_env=os.environ.copy();sdk_env['MANAGED_AGENTS_TEST_TOKEN']=token
 for executable,script in [('node','clients.mjs'),(sys.executable,'clients.py')]:
  with open(RUN/(script+'.log'),'w') as log:
   subprocess.run([executable,str(pathlib.Path(__file__).parent/script),f'http://127.0.0.1:{service}',id,run],env=sdk_env,stdout=log,stderr=subprocess.STDOUT,check=True,timeout=40)
 assert command('lifecycle',{'state':'archived'})['lifecycle']=='archived'
 assert command('lifecycle',{'state':'active'})['lifecycle']=='active'
 assert command('lifecycle',{'state':'deleted'})['lifecycle']=='deleted'
 # Reclaim the sandbox once cancellation has settled.
 for _ in range(100):
  if not files[0].exists(): break
  time.sleep(.1)
 else: raise RuntimeError('deleted Session Sandbox was not reclaimed')
 assert counts['primary']==2,counts
 print(json.dumps({'status':'passed','runId':run,'models':counts,'executions':1,'events':len(page['events']),'directory':str(RUN)}),flush=True)
def run_workspace_files():
 a = start('agent-service', service, replica='A')
 owner = workspace.seed(call)
 on_b = partial(call, endpoint=standby)
 b = None
 def replace_at_gate():
  nonlocal b
  b = start('agent-service', standby, replica='B', internal_port=standby_internal)
  a.kill()
  a.wait(10)
  return on_b, 'B'
 gated = workspace.create(call, 'write with approval', 'approval')
 workspace.write(call, gated, 'A', replace_at_gate=replace_at_gate)
 workspace.read(on_b, gated)
 workspace.read_on_b(on_b, owner, jwt('other'))
 start('tool-worker', hands, internal_port=standby_internal)
 workspace.check_hands(on_b, owner, RUN/'sandboxes')
 workspace.check_postgres(dsn, schema)
 assert b.poll() is None and all(not any((RUN/name).iterdir()) for name in ('A', 'B'))
 print(json.dumps({'status': 'passed', 'scenario': 'workspace-files', 'pids': [a.pid, b.pid],
                   'schema': schema, 'sessions': workspace.sessions, 'runs': workspace.runs}), flush=True)

try:
 print('RUN_DIRECTORY='+str(RUN), flush=True)
 print('POSTGRES_SCHEMA='+schema, flush=True)
 if workspace: run_workspace_files()
 else: run_default()
finally:
 for p in reversed(processes):
  if p.poll() is None:
   p.terminate()
   try:p.wait(40)
   except subprocess.TimeoutExpired:p.kill();p.wait()
 server.shutdown()
 server.server_close()
