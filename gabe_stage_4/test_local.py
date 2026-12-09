from pathlib import Path
import subprocess,time,hashlib,signal
root=Path(__file__).resolve().parent
procs=[]
try:
 for i,cmd in enumerate([['java','Tracker','sample.bin']]+[['java','Peer',str(j),'127.0.0.1','sample.bin'] for j in range(5)]):
  log=open(root/f'test_{i}.log','w')
  procs.append((subprocess.Popen(cmd,cwd=root,stdout=log,stderr=subprocess.STDOUT),log))
  time.sleep(.35)
 deadline=time.monotonic()+40
 while time.monotonic()<deadline:
  if all((root/'peer-data'/f'peer-{j}'/'sample.bin').exists() for j in range(5)):
   break
  time.sleep(.5)
 expected=hashlib.sha256((root/'shared'/'sample.bin').read_bytes()).hexdigest()
 for j in range(5):
  output=root/'peer-data'/f'peer-{j}'/'sample.bin'
  if not output.exists():
   print('FAILED',j,'missing',flush=True)
  else:
   digest=hashlib.sha256(output.read_bytes()).hexdigest()
   print('PEER',j,'HASH MATCH',digest==expected,'SIZE',output.stat().st_size,flush=True)
finally:
 for p,f in procs:
  p.terminate()
 for p,f in procs:
  try:p.wait(timeout=3)
  except subprocess.TimeoutExpired:p.kill()
  f.close()
