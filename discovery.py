#!/usr/bin/env python3
"""Public multi-forge IPTV playlist discovery. All extracted streams stay unverified."""
# Engine build: 2027-01-01; discovery changes trigger the scheduled workflow.
from __future__ import annotations
import hashlib, json, os, re, time
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import quote, urlparse, parse_qsl
import ipaddress
import requests

ROOT = Path(__file__).resolve().parent
DATA = ROOT / "data"
UA = "PlayON-Worldwide-Source-Discovery/1.0"
TIMEOUT = 20
MAX_REPOS_PER_QUERY = 60
MAX_FILES_PER_REPO = 250
MAX_FILE_BYTES = 2_000_000
MAX_NEW_STREAMS_PER_RUN = 20000
SESSION = requests.Session()
SESSION.headers.update({"User-Agent": UA, "Accept": "application/vnd.github+json"})

COUNTRY_TERMS = [
 "Bangladesh IPTV","Bangladesh M3U","Bangla TV playlist","BDIX IPTV",
 "India IPTV","Indian TV M3U","India live TV playlist","United States IPTV",
 "USA TV M3U","United Kingdom IPTV","UK TV playlist","Canada IPTV",
 "Australia IPTV","UAE IPTV","Saudi Arabia IPTV","Germany IPTV","France IPTV",
 "Italy IPTV","Spain IPTV","Japan IPTV","South Korea IPTV","Indonesia IPTV",
 "Malaysia IPTV","Pakistan IPTV","Nepal IPTV","Sri Lanka IPTV","Africa IPTV",
 "Latin America IPTV","worldwide IPTV playlist","public M3U playlist",
 "live TV m3u8 repository","iptv playlist","m3u8 channels"
]
PLAYLIST_EXT = (".m3u",".m3u8",".txt",".json")
ADULT_WORDS = re.compile(r"\b(adult|xxx|porn|hentai|erotic|18\+|18plus|nsfw)\b", re.I)
SECRET_WORDS = re.compile(r"(token|auth|apikey|api_key|password|passwd|secret|session|cookie|signature|sig)", re.I)
URL_RE = re.compile(r"""https?://[^\s<>"']+""", re.I)

def now():
 return datetime.now(timezone.utc).replace(microsecond=0).isoformat()

def load(name,key):
 try:
  obj=json.loads((DATA/name).read_text(encoding="utf-8"))
  if isinstance(obj.get(key),list): return obj
 except Exception: pass
 return {"schema_version":1,key:[]}

def save(name,obj):
 DATA.mkdir(parents=True,exist_ok=True)
 p=DATA/name; tmp=p.with_suffix(".tmp")
 tmp.write_text(json.dumps(obj,ensure_ascii=False,indent=2)+"\n",encoding="utf-8")
 tmp.replace(p)

HOST_LAST_CALL = {}

def get_json(url,params=None):
 host=urlparse(url).hostname or ""
 search_call=(host=="api.github.com" and "/search/" in url)
 min_gap=2.15 if search_call else (0.35 if host in ("api.github.com","gitlab.com","codeberg.org","api.bitbucket.org") else 0.5)
 for attempt in range(4):
  try:
   elapsed=time.monotonic()-HOST_LAST_CALL.get(host,0)
   if elapsed<min_gap: time.sleep(min_gap-elapsed)
   headers={"Authorization":"Bearer "+os.getenv("GITHUB_TOKEN")} if host=="api.github.com" and os.getenv("GITHUB_TOKEN") else None
   r=SESSION.get(url,params=params,headers=headers,timeout=TIMEOUT)
   HOST_LAST_CALL[host]=time.monotonic()
   if r.status_code in (403,429):
    body=(r.text or "")[:500].replace("\\n"," ")
    retry=r.headers.get("Retry-After")
    reset=r.headers.get("X-RateLimit-Reset")
    remaining=r.headers.get("X-RateLimit-Remaining")
    if retry:
     wait=min(300,int(retry))
    elif remaining=="0" and reset:
     wait=max(5,min(900,int(reset)-int(time.time())+2))
    elif r.status_code==429 or "secondary rate limit" in body.lower() or "abuse detection" in body.lower():
     wait=min(300,60*(attempt+1))
    else:
     print("HTTP 403 (not confirmed as rate limit):",host,body)
     return None
    print("Rate limited:",host,"HTTP",r.status_code,"waiting",wait,"seconds")
    if attempt==3: return None
    time.sleep(wait)
    continue
   r.raise_for_status()
   return r.json()
  except Exception as e:
   print("GET failed",url,str(e)[:200])
   if attempt<3: time.sleep(min(30,2**attempt))
 return None

def add_repo(store,host,full,url,branch,description="",hint=""):
 key=host+":"+full.lower()
 item=store["_index"].get(key)
 if item is None:
  obj={"id":key,"host":host,"full_name":full,"url":url,"default_branch":branch or "main",
       "description":(description or "")[:500],"country_hint":hint,
       "first_seen":now(),"last_seen":now(),"scan_status":"discovered"}
  store["repositories"].append(obj); store["_index"][key]=len(store["repositories"])-1
 else:
  obj=store["repositories"][item]; obj["last_seen"]=now()
  if branch: obj["default_branch"]=branch
  if description: obj["description"]=description[:500]
 return store["repositories"][store["_index"][key]]

def discover_github(s):
 for term in COUNTRY_TERMS:
  for page in (1,2):
   d=get_json("https://api.github.com/search/repositories",{"q":term+" in:name,description,readme","sort":"updated","order":"desc","per_page":30,"page":page})
   if not d: break
   for x in d.get("items",[]):
    if x.get("full_name"):
     add_repo(s,"github",x["full_name"],x.get("html_url",""),x.get("default_branch","main"),x.get("description",""),term)
   if page*30>=min(d.get("total_count",0),MAX_REPOS_PER_QUERY): break
   time.sleep(.15)

def discover_gitlab(s):
 for term in COUNTRY_TERMS:
  for page in (1,2):
   d=get_json("https://gitlab.com/api/v4/projects",{"search":term,"visibility":"public","simple":"true","order_by":"last_activity_at","per_page":30,"page":page})
   if not isinstance(d,list) or not d: break
   for x in d:
    if x.get("path_with_namespace"):
     add_repo(s,"gitlab",x["path_with_namespace"],x.get("web_url",""),x.get("default_branch") or "main",x.get("description",""),term)
   time.sleep(.15)

def discover_codeberg(s):
 for term in COUNTRY_TERMS:
  d=get_json("https://codeberg.org/api/v1/repos/search",{"q":term,"limit":50,"page":1})
  if d:
   for x in d.get("data",[]):
    if x.get("full_name"):
     add_repo(s,"codeberg",x["full_name"],x.get("html_url",""),x.get("default_branch") or "main",x.get("description",""),term)
  time.sleep(.15)

def discover_bitbucket(s):
 for term in COUNTRY_TERMS:
  d=get_json("https://api.bitbucket.org/2.0/repositories",{"q":'name~"'+term+'" OR description~"'+term+'"',"pagelen":30,"sort":"-updated_on"})
  if d:
   for x in d.get("values",[]):
    full=(x.get("full_name") or "").strip()
    if full:
     add_repo(s,"bitbucket",full,x.get("links",{}).get("html",{}).get("href",""),(x.get("mainbranch") or {}).get("name","main"),x.get("description",""),term)
  time.sleep(.15)

def list_files(repo):
 host=repo["host"]; full=repo["full_name"]; branch=repo.get("default_branch") or "main"
 out=[]
 if host=="github":
  owner,name=full.split("/",1); b=quote(branch,safe="")
  d=get_json("https://api.github.com/repos/"+owner+"/"+name+"/git/trees/"+b,{"recursive":"1"})
  if d:
   for x in d.get("tree",[]):
    p=x.get("path","")
    if x.get("type")=="blob" and p.lower().endswith(PLAYLIST_EXT):
     out.append({"path":p,"url":"https://raw.githubusercontent.com/"+owner+"/"+name+"/"+b+"/"+quote(p,safe="/")})
 elif host=="gitlab":
  proj=quote(full,safe=""); b=quote(branch,safe="")
  for page in range(1,6):
   d=get_json("https://gitlab.com/api/v4/projects/"+proj+"/repository/tree",{"ref":branch,"recursive":"true","per_page":100,"page":page})
   if not isinstance(d,list) or not d: break
   for x in d:
    p=x.get("path","")
    if x.get("type")=="blob" and p.lower().endswith(PLAYLIST_EXT):
     out.append({"path":p,"url":"https://gitlab.com/"+full+"/-/raw/"+b+"/"+quote(p,safe="/")})
 elif host=="codeberg":
  owner,name=full.split("/",1); b=quote(branch,safe="")
  d=get_json("https://codeberg.org/api/v1/repos/"+owner+"/"+name+"/git/trees/"+b,{"recursive":"true"})
  if d:
   for x in d.get("tree",[]):
    p=x.get("path","")
    if x.get("type")=="blob" and p.lower().endswith(PLAYLIST_EXT):
     out.append({"path":p,"url":"https://codeberg.org/"+owner+"/"+name+"/raw/branch/"+b+"/"+quote(p,safe="/")})
 elif host=="bitbucket":
  workspace,slug=full.split("/",1); b=quote(branch,safe="")
  d=get_json("https://api.bitbucket.org/2.0/repositories/"+workspace+"/"+slug+"/src/"+b+"/",{"pagelen":100})
  if d:
   for x in d.get("values",[]):
    p=x.get("path","")
    if x.get("type")=="commit_file" and p.lower().endswith(PLAYLIST_EXT):
     out.append({"path":p,"url":"https://bitbucket.org/"+workspace+"/"+slug+"/raw/"+b+"/"+quote(p,safe="/")})
 return out[:MAX_FILES_PER_REPO]

def safe_url(u):
 u=u.strip().rstrip("),.;]}")
 try:
  p=urlparse(u)
  if p.scheme not in ("http","https") or not p.hostname or p.username or p.password: return False,"invalid_or_credentials"
  host=p.hostname.lower()
  if host=="localhost" or host.endswith(".local"): return False,"local_host"
  try:
   ip=ipaddress.ip_address(host)
   if ip.is_private or ip.is_loopback or ip.is_link_local or ip.is_reserved: return False,"private_ip"
  except ValueError: pass
  if len(u)>4096: return False,"url_too_long"
  if any(SECRET_WORDS.search(k) for k,v in parse_qsl(p.query,keep_blank_values=True)): return False,"secret_parameter"
  if re.search(r"(token|auth|sig|signature|expires|exp)=.{8,}",p.query,re.I): return False,"possibly_ephemeral"
  return True,""
 except Exception: return False,"malformed_url"

def redact(u):
 p=urlparse(u)
 return p.scheme+"://"+p.netloc+p.path+("? [REDACTED]" if p.query else "")

def fetch_text(url):
 try:
  r=SESSION.get(url,timeout=TIMEOUT,stream=True); r.raise_for_status()
  chunks=[]; size=0
  for c in r.iter_content(65536):
   size+=len(c)
   if size>2_000_000: return None
   chunks.append(c)
  return b"".join(chunks).decode("utf-8",errors="replace")
 except Exception as e:
  print("File fetch failed",url,str(e)[:160]); return None

def scan(repo,f,fs,ss,qs):
 path=f["path"]; fid=hashlib.sha256((repo["id"]+":"+path).encode()).hexdigest()
 obj={"id":fid,"repository_id":repo["id"],"host":repo["host"],"repository":repo["full_name"],"path":path,"url":f["url"],"last_seen":now(),"status":"indexed"}
 if fid in fs["_index"]: fs["playlist_files"][fs["_index"][fid]].update(obj)
 else: fs["_index"][fid]=len(fs["playlist_files"]); fs["playlist_files"].append(obj)
 if ADULT_WORDS.search(path) or ADULT_WORDS.search(repo["full_name"]):
  qs["items"].append({"id":fid,"reason":"adult_or_restricted_path","source":obj,"checked_at":now()}); return
 body=fetch_text(f["url"])
 if body is None: return
 label=""
 for line in body.splitlines():
  line=line.strip()
  if line.startswith("#EXTINF"): label=line[:1000]; continue
  if not line or line.startswith("#"): continue
  for raw in URL_RE.findall(line):
   ok,reason=safe_url(raw)
   if ADULT_WORDS.search(label):
    qs["items"].append({"id":hashlib.sha256(raw.encode()).hexdigest(),"reason":"adult_metadata","url":redact(raw),"repository":repo["full_name"],"file":path,"checked_at":now()}); continue
   if not ok:
    qs["items"].append({"id":hashlib.sha256(raw.encode()).hexdigest(),"reason":reason,"url":redact(raw),"repository":repo["full_name"],"file":path,"checked_at":now()}); continue
   sid=hashlib.sha256(raw.encode()).hexdigest()
   if sid in ss["_index"]:
    ss["streams"][ss["_index"][sid]]["last_seen"]=now()
   elif len(ss["streams"])<20000:
    ss["_index"][sid]=len(ss["streams"])
    ss["streams"].append({"id":sid,"url":raw,"repository_id":repo["id"],"repository":repo["full_name"],"host":repo["host"],"playlist_file":path,"extinf":label,"first_seen":now(),"last_seen":now(),"review_status":"unverified","playback_tested":False,"rights_verified":False,"country_hint":repo.get("country_hint","")})
  label=""

def main():
 DATA.mkdir(exist_ok=True)
 rs=load("repositories.json","repositories"); fs=load("playlist_files.json","playlist_files")
 ss=load("streams_unverified.json","streams"); qs=load("quarantine.json","items")
 for obj,key in ((rs,"repositories"),(fs,"playlist_files"),(ss,"streams")):
  obj["_index"]={x["id"]:i for i,x in enumerate(obj[key]) if x.get("id")}
 print("Discovering public repos: GitHub, GitLab, Codeberg, Bitbucket")
 discover_github(rs); discover_gitlab(rs); discover_codeberg(rs); discover_bitbucket(rs)
 repos=sorted(rs["repositories"],key=lambda x:x.get("last_scanned",""))
 print("Known repositories:",len(repos))
 for n,repo in enumerate(repos,1):
  try:
   candidates=list_files(repo)
   for f in candidates: scan(repo,f,fs,ss,qs)
   repo["last_scanned"]=now(); repo["scan_status"]="scanned"; repo["playlist_file_count"]=len(candidates)
  except Exception as e:
   repo["scan_status"]="error"; repo["last_error"]=str(e)[:300]
  if n%20==0: print("Scanned",n,"/",len(repos))
  time.sleep(.1)
 for obj in (rs,fs,ss): obj.pop("_index",None)
 save("repositories.json",rs); save("playlist_files.json",fs)
 save("streams_unverified.json",ss); save("quarantine.json",qs)
 print("Complete:",len(rs["repositories"]),"repos;",len(fs["playlist_files"]),"playlist files;",len(ss["streams"]),"unverified candidates;",len(qs["items"]),"quarantine records")

if __name__=="__main__": main()
