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
import sys, tempfile, psycopg, base64, contextlib, hashlib, hmac, itertools, json, os, pathlib, select, socket, socketserver, subprocess, threading, time, urllib.parse, urllib.request, urllib.error, uuid
from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
ROOT=pathlib.Path(__file__).resolve().parents[3]
RUN=pathlib.Path(tempfile.mkdtemp(prefix='managed-durable-process-'))
schema='managed_test_'+uuid.uuid4().hex
dsn=os.environ['DURABLE_TEST_PG_DSN']
pg=psycopg.conninfo.conninfo_to_dict(dsn)
with psycopg.connect(dsn,autocommit=True) as conn:conn.execute(psycopg.sql.SQL('CREATE SCHEMA {}').format(psycopg.sql.Identifier(schema)))
workdirs={name:RUN/name for name in ('replica-a','replica-b')}
for directory in workdirs.values():
 directory.mkdir(mode=0o555)
workspace=pathlib.Path('/workspace')
assert not workspace.exists(), 'Run this fixture without a local /workspace mount'
marker='workspace-marker-'+uuid.uuid4().hex
actor={'user':'owner','key_hash':'','internal':False}
policy={'tenant':'tenant','namespace':'default','scope_id':'a'*64,'enabled':True,'revision_policy':True,'valid_until':int(time.time()*1000)+600000,'humans':{'owner':['read','invoke','approve','cancel','interact']}}
resolved={'session':{'ownerId':'owner','agentId':'agent-fixture','agentVersion':1,'environmentId':'local-fixture'},'agentSnapshot':{'name':'process-fixture','model':'fixture','system':'private fixture prompt','maxIters':8,'tools':[{'type':'agent_toolset','configs':[{'name':'execute','enabled':True,'permissionPolicy':{'type':'always_ask'}}]}]},'definitionFiles':{'skills/fixture/SKILL.md':'---\nname: fixture\ndescription: Integration fixture\n---\nTest skill.'},'environment':{'type':'local','config':{}}}
counts={'primary':0,'auxiliary':0,'cancellation':0}
model_steps=[]
cancelling=threading.Event()
cancelled=threading.Event()
restart_hands=os.getenv('DURABLE_TEST_RESTART_HANDS')=='1'
gated_command='printf executed >> durable-once.txt; while [ ! -f durable-release.txt ]; do sleep 0.1; done; printf done'
def tool_call(name, arguments):
 return {'role':'assistant','tool_calls':[{'index':0,'id':'fixture-'+name,'type':'function',
          'function':{'name':name,'arguments':json.dumps(arguments)}}]}
class Fixture(BaseHTTPRequestHandler):
 def log_message(self,*args): pass
 def do_GET(self):
  path=urllib.parse.urlsplit(self.path).path
  if path=='/api/internal/agent-revisions/models':
   return self.reply({'revision':1,'defaultAlias':'fixture','providers':[],'models':[]})
  if path=='/api/internal/agent-revisions/heads': return self.reply([])
  if path=='/api/internal/agent-revisions/policies/'+policy['scope_id']: return self.reply(policy)
  self.send_error(404)
 def reply(self,body):
  b=json.dumps(body).encode();self.send_response(200);self.send_header('Content-Type','application/json');self.send_header('Content-Length',str(len(b)));self.end_headers();self.wfile.write(b)
 def do_POST(self):
  body=json.loads(self.rfile.read(int(self.headers.get('Content-Length',0))))
  if self.path=='/api/internal/session-account':
   return self.reply({'user':body['userId'],'version':1})
  if self.path=='/api/internal/agent-revisions/resolve':
   return self.reply({'principal':'platform-user:owner','policy':policy,'resolved':resolved,
                      'view':{'agentId':'agent-fixture','agentVersion':1}})
  if not self.path.endswith('/chat/completions'): return self.send_error(404)
  primary=any(t.get('function',{}).get('name')=='execute' for t in body.get('tools',[]))
  if primary and cancelling.is_set():
   counts['cancellation']+=1
   cancelled.wait(30)
   return
  counts['primary' if primary else 'auxiliary']+=1
  finish='stop'
  if primary:
   # The model binding is frozen; each JVM resolves its own fixture credential at runtime.
   replica=self.headers['Authorization'].removeprefix('Bearer fixture-key-')
   results={m.get('tool_call_id'):str(m.get('content')) for m in body['messages'] if m.get('role')=='tool'}
   if 'fixture-memory_save' not in results:
    step='save'
    delta=tool_call('memory_save',{'content':'- [user] '+marker})
   elif 'fixture-execute' not in results:
    step='execute'
    assert 'Saved 1 memory' in results['fixture-memory_save'],results
    delta=tool_call('execute',{'command':gated_command,'timeout_seconds':180})
   elif 'fixture-memory_get' not in results:
    step='read'
    assert 'done' in results['fixture-execute'],results
    delta=tool_call('memory_get',{'path':'MEMORY.md','startLine':1,'endLine':20})
   else:
    step='finish'
    assert marker in results['fixture-memory_get'],results
    delta={'role':'assistant','content':'fixture finished'}
   model_steps.append((replica,step))
   if 'tool_calls' in delta: finish='tool_calls'
  else: delta={'role':'assistant','content':'NO_REPLY'}
  self.send_response(200);self.send_header('Content-Type','text/event-stream');self.end_headers()
  for d,f in [(delta,None),({},finish)]:
   chunk={'id':'fixture-'+str(sum(counts.values())),'object':'chat.completion.chunk','created':int(time.time()),'model':'fixture','choices':[{'index':0,'delta':d,'finish_reason':f}]}
   self.wfile.write(('data: '+json.dumps(chunk)+'\n\n').encode())
  self.wfile.write(b'data: [DONE]\n\n');self.wfile.flush()

class ForwardConnection(socketserver.BaseRequestHandler):
 def handle(self):
  # Preserve HTTP and SSE bytes; choose a backend once per TCP connection.
  try:
   with socket.create_connection(('127.0.0.1',self.server.target),timeout=5) as upstream:
    upstream.settimeout(None)
    peers={self.request:upstream,upstream:self.request}
    while True:
     for source in select.select(list(peers),[],[])[0]:
      data=source.recv(65536)
      if not data: return
      peers[source].sendall(data)
  except OSError:
   # A crash or an SSE client disconnect closes the other side as well.
   return

class ReplicaRoute(socketserver.ThreadingTCPServer):
 daemon_threads=True

 def __init__(self,target):
  super().__init__(('127.0.0.1',0),ForwardConnection)
  self.target=target
  self.url=f'http://127.0.0.1:{self.server_address[1]}'
  threading.Thread(target=self.serve_forever,daemon=True).start()

# Bind the fixture listeners while all JVM ports are still reserved.
reservations=[socket.socket() for _ in range(6)]
try:
 for reservation in reservations: reservation.bind(('127.0.0.1',0))
 service,internal,standby,standby_internal,hands,gateway=[
  reservation.getsockname()[1] for reservation in reservations]
 public_route=ReplicaRoute(service)
 hands_route=ReplicaRoute(internal)
 server=ThreadingHTTPServer(('127.0.0.1',0),Fixture)
 fixture=server.server_port
finally:
 for reservation in reservations: reservation.close()
threading.Thread(target=server.serve_forever,daemon=True).start()
secret='fixture-jwt-secret-of-at-least-thirty-two-bytes'
def b64(x):return base64.urlsafe_b64encode(x).decode().rstrip('=')
def jwt(user):
 unsigned=b64(json.dumps({'alg':'HS256','typ':'JWT'}).encode())+'.'+b64(json.dumps({'sub':user,'exp':int(time.time())+600}).encode())
 return unsigned+'.'+b64(hmac.new(secret.encode(),unsigned.encode(),hashlib.sha256).digest())
token=jwt('owner')
base=os.environ.copy();base.update({'MANAGED_DURABLE_JDBC_URL':f"jdbc:postgresql://{pg.get('host','localhost')}:{pg.get('port','5432')}/{pg.get('dbname','postgres')}?currentSchema={schema}",'MANAGED_DURABLE_JDBC_USER':pg.get('user','postgres'),'MANAGED_DURABLE_JDBC_PASSWORD':pg.get('password',''),'MANAGED_DURABLE_INITIALIZE_SCHEMA':'true','MANAGED_DURABLE_MQ_ENDPOINT':os.environ['DURABLE_TEST_MQ_ENDPOINT'],'MANAGED_DURABLE_MQ_NAMESPACE':os.getenv('DURABLE_TEST_MQ_NAMESPACE','managed-local'),'MANAGED_AGENTS_VAULT_MASTER_KEY':'fixture-secret-of-at-least-thirty-two-bytes','MANAGED_AGENTS_JWT_SECRET':secret,'MANAGED_AGENTS_INTERNAL_TOKEN':'fixture-control','MANAGED_AGENTS_HANDS_TOKEN':'fixture-hands','MANAGED_DURABLE_SERVICE_URL':f'http://127.0.0.1:{internal}/internal/durable/','MANAGED_DURABLE_INTERNAL_PORT':str(internal),'MANAGED_AGENTS_CONTROL_PLANE_URL':f'http://127.0.0.1:{fixture}','MANAGED_MODEL_FIXTURE':'fixture-key','MANAGED_DURABLE_MODEL_BINDINGS':json.dumps({'fixture':{'provider':'openai','id':'fixture','api':'openai-completions','credentialEnv':'MANAGED_MODEL_FIXTURE','baseUrl':f'http://127.0.0.1:{fixture}/v1'}}),'MANAGED_DURABLE_LOCAL_SANDBOX_ENABLED':'true','MANAGED_DURABLE_LOCAL_SANDBOX_DIRECTORY':str(RUN/'sandboxes'),'MANAGED_DURABLE_BRAIN_PARALLELISM':'1','MANAGED_DURABLE_HANDS_PARALLELISM':'1'})
processes=[]
routes=[public_route,hands_route]
def start(role,p,*,replica=None,internal_port=internal,upstream=None):
 jar=ROOT/'managed-agents'/role/'target'/f'managed-agents-{role}-2.1.0-SNAPSHOT-exec.jar'
 env=base.copy();env['MANAGED_AGENTS_PORT']=str(p)
 env['MANAGED_DURABLE_OBJECTS']='database'
 env['MANAGED_DURABLE_INTERNAL_PORT']=str(internal_port)
 if replica: env['MANAGED_MODEL_FIXTURE']='fixture-key-'+replica
 if role=='tool-worker': env['MANAGED_DURABLE_SERVICE_URL']=upstream+'/internal/durable/'
 if role=='gateway':
  env['MANAGED_AGENTS_GATEWAY_PORT']=str(p)
  env['MANAGED_AGENTS_AGENT_SERVICE_URL']=upstream
 with open(RUN/(role+'-'+str(len(processes))+'.log'),'w') as log:
  proc=subprocess.Popen(['java','-Xmx384m','-jar',str(jar)],cwd=workdirs.get(replica),env=env,stdout=log,stderr=subprocess.STDOUT)
 processes.append(proc)
 health=f'http://127.0.0.1:{p}/actuator/health'
 if role=='gateway':
  # The gateway blocks Actuator. A Durable NOT_FOUND proves it reached Agent Service.
  health=f'http://127.0.0.1:{p}/v1/sessions/missing-fixture-session'
 for _ in range(180):
  if proc.poll() is not None: raise RuntimeError(f'{role} exited; log={log.name}')
  try:
   request=urllib.request.Request(health,headers={'Authorization':'Bearer '+token})
   with urllib.request.urlopen(request,timeout=1) as r:
    if r.status==200:return proc
  except urllib.error.HTTPError as error:
   if role=='gateway' and error.code==404 and b'NOT_FOUND' in error.read(): return proc
  except (OSError,urllib.error.URLError):pass
  time.sleep(.5)
 raise RuntimeError('startup timeout '+role)
def call(path,body=None,*,bearer=token):
 req=urllib.request.Request(f'http://127.0.0.1:{gateway}'+path,data=None if body is None else json.dumps(body).encode(),headers={'Content-Type':'application/json','Authorization':'Bearer '+bearer,'Idempotency-Key':'fixture-'+hashlib.sha256((path+json.dumps(body)).encode()).hexdigest()})
 try:
  with urllib.request.urlopen(req,timeout=10) as r:return json.load(r)
 except urllib.error.HTTPError as e:raise RuntimeError(str(e)+' '+e.read().decode())
def command(op,payload,**options):return call('/v1/sessions/'+id+'/requests',{'operation':op,'payload':payload},**options)
def committed_events(cursor,timeout=55):
 request=urllib.request.Request(f'http://127.0.0.1:{gateway}/v1/sessions/{id}/events/stream',
  headers={'Authorization':'Bearer '+token,'Last-Event-ID':cursor,'Accept':'text/event-stream'})
 with urllib.request.urlopen(request,timeout=timeout) as response:
  frame={}
  deadline=time.monotonic()+90
  for line in response:
   assert time.monotonic()<deadline, 'SSE did not deliver the expected events before the deadline'
   line=line.decode().rstrip('\r\n')
   if not line:
    assert frame.get('event')!='resync',frame
    if 'id' in frame and 'data' in frame:
     event=json.loads(frame['data'])
     assert frame['id']==event['cursor'] and frame['event']==event['type'],event
     # The caller can restart Hands between reads; charge only time spent reading SSE.
     paused_at=time.monotonic()
     yield event
     deadline+=time.monotonic()-paused_at
    frame={}
   elif ':' in line and not line.startswith(':'):
    name,value=line.split(':',1)
    frame[name]=value.lstrip(' ')

def cancel_unreleased_tool():
 # The local runner is detached from Hands. Use its cancellation marker
 # after the JVMs stop, so no new tool requests can race this cleanup.
 pending=[]
 for request in (RUN/'sandboxes').glob('*/.durable-executions/*/request.json'):
  saved=json.loads(request.read_text())
  if saved['tool']!='sandbox.exec' or saved['arguments'].get('command')!=gated_command:
   continue
  job=request.parent
  result=job/'result.json'
  if result.exists():continue
  (job/'cancel').touch()
  if (job/'started').exists() or (job/'launcher.json').exists():
   pending.append(result)
 # The runner publishes the terminal result after reaping the shell.
 deadline=time.monotonic()+5
 while any(not result.exists() for result in pending):
  if time.monotonic()>=deadline:
   raise RuntimeError('Cancelled sandbox tool did not exit before cleanup deadline')
  time.sleep(.05)

tool_released=False
try:
 print('RUN_DIRECTORY='+str(RUN),flush=True)
 print('POSTGRES_SCHEMA='+schema,flush=True)
 svc=start('agent-service',service,replica='replica-a')
 start('gateway',gateway,upstream=public_route.url)
 id=call('/v1/sessions',{'agent':'fixture'})['id']
 try:
  call('/v1/sessions/'+id+'/events?cursor=not-a-durable-cursor')
  raise AssertionError('Invalid cursor was accepted')
 except RuntimeError as error:
  assert 'HTTP Error 400' in str(error) and 'INVALID' in str(error),str(error)
 submission={'input':'Save the fact, run the execute tool once, then read the saved fact.','maxModelCalls':10}
 receipt=command('submit',submission);run=receipt['runId']
 for _ in range(180):
  interactions=command('interactions',{'runId':run})
  if interactions: break
  time.sleep(.2)
 else: raise RuntimeError('replica A did not reach tool approval')
 assert len(interactions)==1 and interactions[0]['kind']=='confirmation',interactions
 assert command('submit',submission)==receipt
 assert model_steps==[('replica-a','save'),('replica-a','execute')],model_steps
 approval={'runId':run,'interactionId':interactions[0]['id'],'response':True}
 approved=command('respond',approval)
 path='/v1/sessions/'+id+'/events'
 for _ in range(180):
  events=call(path+'?limit=1000')['events']
  requested=[event for event in events if event['type']=='tool.requested' and event['runId']==run]
  if requested: break
  time.sleep(.2)
 else: raise RuntimeError('replica A did not durably request the tool')
 assert len(requested)==1,requested
 execution_id=requested[0]['data']['executionId']
 other=start('agent-service',standby,replica='replica-b',internal_port=standby_internal)
 wp=start('tool-worker',hands,upstream=hands_route.url)
 for _ in range(300):
  files=list((RUN/'sandboxes').glob('*/durable-once.txt'))
  if files: break
  time.sleep(.2)
 else: raise RuntimeError('hands did not execute')
 # The provider blocks on a file until after the crash, so A cannot consume the result.
 execution=files[0]
 release=execution.with_name('durable-release.txt')
 gate_deadline=time.monotonic()+75
 waiting=command('run',{'runId':run})
 assert waiting['status']=='WAITING' and not release.exists(),waiting
 before=call(path+'?limit=1000')['events']
 assert not any(event['type']=='tool.result.accepted' and
                event['data'].get('executionId')==execution_id for event in before),before
 with contextlib.closing(committed_events(before[-3]['cursor'],timeout=10)) as stream_from_a:
  last_on_a=next(stream_from_a)
 assert last_on_a==before[-2],last_on_a
 assert other.poll() is None
 svc.kill();svc.wait(10)
 public_route.target=standby
 hands_route.target=standby_internal
 print(json.dumps({'killedReplicaA':svc.pid,'liveReplicaB':other.pid,'runId':run,
                   'executionId':execution_id,'lastSequenceOnA':last_on_a['sequence'],
                   'initialHands':wp.pid}),flush=True)
 initial_hands=wp
 with contextlib.closing(committed_events(last_on_a['cursor'])) as stream_from_b:
  first_on_b=next(stream_from_b)
  assert first_on_b==before[-1],first_on_b
  assert command('run',{'runId':run})['status']=='WAITING'
  if restart_hands:
   # Keep the detached tool blocked while the old worker drains and exits.
   wp.terminate()
   wp.wait(40)
   pending=call(path+'?limit=1000')['events']
   assert not any(event['type']=='tool.result.accepted' and
                  event['data'].get('executionId')==execution_id for event in pending),pending
   print(json.dumps({'handsExitedBeforeRelease':wp.pid,'executionId':execution_id}),flush=True)
  assert time.monotonic()<gate_deadline, 'Tool release gate exceeded its deadline'
  release.touch()
  tool_released=True
  if restart_hands:
   wp=start('tool-worker',hands,upstream=hands_route.url)
  previous=int(last_on_a['sequence'])
  resumed=[]
  for event in itertools.chain([first_on_b],stream_from_b):
   assert event['session']['sessionId']==id and int(event['sequence'])==previous+1,event
   resumed.append(event)
   previous=int(event['sequence'])
   if event['runId']==run:
    assert event['type'] not in ('run.failed','run.cancelled'),event
    if event['type']=='run.succeeded': break
  else: raise AssertionError(f'SSE closed before Run {run} succeeded; last sequence={previous}')
 assert wp.poll() is None and (wp is initial_hands) == (not restart_hands)
 assert command('submit',submission)==receipt
 assert command('respond',approval)==approved
 try:
  call('/v1/sessions/'+id,bearer=jwt('other'))
 except RuntimeError as error:
  assert 'HTTP Error 403' in str(error),str(error)
 else: raise AssertionError('replica B authorized another user')
 result=command('run',{'runId':run})
 assert result['status']=='SUCCEEDED' and result['runId']==run,result
 assert list((RUN/'sandboxes').glob('*/durable-once.txt'))==[execution]
 assert execution.read_text()=='executed',execution.read_text()
 expected_steps=[('replica-a','save'),('replica-a','execute'),
                 ('replica-b','read'),('replica-b','finish')]
 assert model_steps==expected_steps,model_steps
 assert other.poll() is None and not workspace.exists()
 assert all(not any(directory.iterdir()) for directory in workdirs.values())
 for event_type in ('tool.result.accepted','tool.result.applied'):
  matching=[event for event in resumed if event['type']==event_type and event['runId']==run]
  assert len(matching)==1 and matching[0]['data']['executionId']==execution_id,matching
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
 env=os.environ.copy();env.update({'MANAGED_AGENTS_AGENT_SERVICE_TEST_URL':f'http://127.0.0.1:{standby}','MANAGED_AGENTS_AGENT_SERVICE_TEST_CONTEXT':json.dumps(origin),'MANAGED_AGENTS_AGENT_SERVICE_TEST_TOKEN':'fixture-control'})
 with open(RUN/'go-client.log','w') as log:
  subprocess.run(['go','test','-p','2','./internal/product','-run','^TestManagedRuntimeLiveAgentService$','-count=1','-v'],cwd=ROOT/'managed-agents/control-plane',env=env,stdout=log,stderr=subprocess.STDOUT,check=True,timeout=120)
 cancelled.set()
 sdk_env=os.environ.copy();sdk_env['MANAGED_AGENTS_TEST_TOKEN']=token
 for executable,script in [('node','clients.mjs'),(sys.executable,'clients.py')]:
  with open(RUN/(script+'.log'),'w') as log:
   subprocess.run([executable,str(pathlib.Path(__file__).parent/script),f'http://127.0.0.1:{gateway}',id,run],env=sdk_env,stdout=log,stderr=subprocess.STDOUT,check=True,timeout=40)
 assert command('lifecycle',{'state':'archived'})['lifecycle']=='archived'
 assert command('lifecycle',{'state':'active'})['lifecycle']=='active'
 assert command('lifecycle',{'state':'deleted'})['lifecycle']=='deleted'
 # Reclaim the sandbox once cancellation has settled.
 for _ in range(100):
  if not execution.exists(): break
  time.sleep(.1)
 else: raise RuntimeError('deleted Session Sandbox was not reclaimed')
 assert counts['primary']==len(expected_steps) and model_steps==expected_steps,model_steps
 print(json.dumps({'status':'passed','runId':run,'models':counts,'modelSteps':model_steps,
                   'executions':1,'events':len(page['events']),'resumedSequence':first_on_b['sequence'],
                   'terminalSequence':resumed[-1]['sequence'],'finalHands':wp.pid,
                   'directory':str(RUN)}),flush=True)
finally:
 for p in reversed(processes):
  if p.poll() is None:
   p.terminate()
   try:p.wait(40)
   except subprocess.TimeoutExpired:p.kill();p.wait()
 if not tool_released:
  try:cancel_unreleased_tool()
  except (OSError,ValueError,RuntimeError) as error:
   print(f'Sandbox cleanup failed: {error}',file=sys.stderr,flush=True)
 for route in routes:
  route.shutdown()
  route.server_close()
 server.shutdown()
