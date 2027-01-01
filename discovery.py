#!/usr/bin/env python3
"""PlayON adaptive public source discovery. New streams remain unverified."""
from __future__ import annotations
import hashlib, ipaddress, json, os, re, time
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import quote, urlparse, parse_qsl
import requests

ROOT = Path(__file__).resolve().parent
DATA = ROOT / "data"
UA = "PlayON-Worldwide-Discovery/2.0"
TIMEOUT = 18
MAX_NEW_STREAMS_PER_RUN = 5000
NEW_STREAMS_THIS_RUN = 0
MAX_REPOS_TO_SCAN = 20
MAX_FILES_PER_REPO = 300
MAX_FILE_BYTES = 2_000_000
SEED_CONFIG = "https://raw.githubusercontent.com/Avijeet72/my-playlist/main/playon-sources.json"
BASE_TERMS = [
 "iptv playlist", "public m3u", "live tv m3u8", "tv channels playlist",
 "Bangladesh IPTV", "Bangla TV playlist", "India IPTV", "Indian TV playlist",
 "USA IPTV", "UK IPTV", "Canada IPTV", "Australia IPTV", "UAE IPTV",
 "Germany IPTV", "France IPTV", "Japan IPTV", "South Korea IPTV",
 "Indonesia IPTV", "Malaysia IPTV", "Pakistan IPTV", "Nepal IPTV",
 "Sri Lanka IPTV", "Africa IPTV", "Latin America IPTV", "worldwide tv playlist", "iptv-org", "free iptv m3u", "public m3u playlist", "github iptv playlist", "live tv m3u", "m3u8 channels", "iptv channels list", "open source iptv", "public live tv streams", "tv playlist repository", "iptv m3u github", "streaming playlist m3u8", "free-to-air m3u", "worldwide m3u playlist", "radio tv m3u playlist"
]
PLAYLIST_EXT = (".m3u", ".m3u8", ".json", ".txt", ".yaml", ".yml")
DOC_EXT = (".md", ".rst")
ADULT = re.compile(r"\b(adult|xxx|porn|hentai|erotic|18\+|18plus|nsfw)\b", re.I)
SECRET_KEY = re.compile(r"(token|auth|apikey|api_key|password|passwd|secret|session|cookie|signature|^sig$)", re.I)
URL_RE = re.compile(r"https?://[^\s<>\x22']+", re.I)
STOP = set("the and for with from playlist playlists repository repositories source sources channel channels live public github gitlab codeberg bitbucket iptv m3u m3u8 tv json raw main master branch update updated auto extinf tvg logo jpg jpeg png webp video images upload poster storage wikipedia wikimedia test fake epg".split())
S = requests.Session()
S.headers.update({"User-Agent": UA, "Accept": "application/vnd.github+json"})
LAST_CALL = {}
BLOCKED_HOSTS = {}

def now():
 return datetime.now(timezone.utc).replace(microsecond=0).isoformat()

def load(name, key):
 try:
  x=json.loads((DATA/name).read_text(encoding="utf-8"))
  if isinstance(x.get(key),list): return x
 except Exception: pass
 return {"schema_version":2,key:[]}

def save(name, obj):
 DATA.mkdir(parents=True,exist_ok=True)
 p=DATA/name; t=p.with_suffix(".tmp")
 t.write_text(json.dumps(obj,ensure_ascii=False,indent=2)+"\n",encoding="utf-8"); t.replace(p)

def request(url, params=None, raw=False):
 host=urlparse(url).hostname or ""
 if host in BLOCKED_HOSTS:
  return None
 search=host=="api.github.com" and "/search/" in url
 gap=2.2 if search else (0.4 if host in ("api.github.com","gitlab.com","codeberg.org","api.bitbucket.org") else 0.25)
 for attempt in range(4):
  wait=gap-(time.monotonic()-LAST_CALL.get(host,0))
  if wait>0: time.sleep(wait)
  headers={}
  if host=="api.github.com" and os.getenv("GITHUB_TOKEN"):
   headers["Authorization"]="Bearer "+os.environ["GITHUB_TOKEN"]
  if host=="gitlab.com" and os.getenv("GITLAB_TOKEN"):
   headers["PRIVATE-TOKEN"]=os.environ["GITLAB_TOKEN"]
  if host=="api.bitbucket.org" and os.getenv("BITBUCKET_USERNAME") and os.getenv("BITBUCKET_APP_PASSWORD"):
   import base64
   v=os.environ["BITBUCKET_USERNAME"]+":"+os.environ["BITBUCKET_APP_PASSWORD"]
   headers["Authorization"]="Basic "+base64.b64encode(v.encode()).decode()
  try:
   r=S.get(url,params=params,headers=headers,timeout=TIMEOUT,stream=raw)
   LAST_CALL[host]=time.monotonic()
   if r.status_code in (403,429):
    body=(r.text or "")[:300].replace("\n"," ")
    # Do not burn the entire Actions runtime sleeping on a host-wide API limit.
    # Pause this host for the rest of this run; the next scheduled run retries it.
    if r.status_code==403 and not (
      r.headers.get("X-RateLimit-Remaining")=="0" or
      "secondary rate limit" in body.lower() or
      "abuse detection" in body.lower()
    ):
     print("ACCESS_DENIED",host,"403_not_confirmed_rate_limit",body)
    else:
     print("RATE_LIMIT_HOST_PAUSED",host,r.status_code,"retry_next_workflow_run")
    BLOCKED_HOSTS[host]="rate_or_permission_limit"
    return None
   if r.status_code==404 and host=="api.bitbucket.org":
    print("BITBUCKET_API_404_HOST_PAUSED","endpoint_unavailable")
    BLOCKED_HOSTS[host]="endpoint_404"
    return None
   r.raise_for_status()
   if raw:
    chunks=[]; size=0
    for c in r.iter_content(65536):
     size+=len(c)
     if size>MAX_FILE_BYTES: return None
     chunks.append(c)
    return b"".join(chunks).decode("utf-8",errors="replace")
   return r.json()
  except Exception as e:
   print("REQUEST_FAILED",host,str(e)[:180])
   if attempt<3: time.sleep(min(20,2**attempt))
 return None

def add_repo(store, host, full, url, branch, description="", hint="", seed=False):
 full=(full or "").strip()
 if not full: return
 key=host+":"+full.lower(); idx=store["_index"].get(key)
 if idx is None:
  obj={"id":key,"host":host,"full_name":full,"url":url,"default_branch":branch or "main",
       "description":(description or "")[:500],"country_hint":hint,"seed_source":bool(seed),
       "discovery_query":hint if not seed else "PlayON seed config",
       "discovery_status":"seed" if seed else "candidate",
       "first_seen":now(),"last_seen":now(),"scan_status":"discovered"}
  store["_index"][key]=len(store["repositories"]); store["repositories"].append(obj)
 else:
  obj=store["repositories"][idx]; obj["last_seen"]=now()
  if branch: obj["default_branch"]=branch
  if description: obj["description"]=description[:500]
  obj["seed_source"]=obj.get("seed_source",False) or bool(seed)
 return store["repositories"][store["_index"][key]]

def add_seed_repositories(rs):
 cfg=request(SEED_CONFIG)
 if not isinstance(cfg,dict):
  print("SEED_CONFIG_UNAVAILABLE"); return
 count=0
 for x in cfg.get("repository_sources",[]):
  if not isinstance(x,dict): continue
  owner=x.get("owner",""); name=x.get("repo",""); host="github"
  if owner and name:
   add_repo(rs,host,owner+"/"+name,"https://github.com/"+owner+"/"+name,x.get("branch","main"),hint="playon_seed",seed=True); count+=1
 for x in cfg.get("playlists",[]):
  u=x.get("source_url","")
  p=urlparse(u)
  m=re.search(r"(?:raw\.githubusercontent\.com|github\.com)/([^/]+)/([^/]+)",p.netloc+"/"+p.path)
  if m:
   owner,repo=m.group(1),m.group(2)
   branch="main"
   parts=p.path.strip("/").split("/")
   if p.netloc=="raw.githubusercontent.com" and len(parts)>2:
    branch=parts[4] if len(parts)>4 and parts[2]=="refs" and parts[3]=="heads" else parts[2]
   add_repo(rs,"github",owner+"/"+repo,"https://github.com/"+owner+"/"+repo,branch,hint="playon_playlist_seed",seed=True); count+=1
 print("PLAYON_SEEDS_IMPORTED",count)

def words(*values):
 out=[]
 for v in values:
  if not isinstance(v,str): continue
  for w in re.findall(r"[a-zA-Z][a-zA-Z0-9_-]{2,}",v.lower()):
   if w not in STOP and not w.isdigit() and w not in out: out.append(w)
 return out

def learn_terms(rs, fs, ss):
 counts=Counter()
 for r in rs["repositories"]:
  counts.update(words(r.get("full_name",""),r.get("description",""),r.get("country_hint","")))
 for f in fs["playlist_files"]:
  counts.update(words(f.get("path","")))
 for st in ss["streams"][-5000:]:
  counts.update(words(st.get("extinf","")))
 learned=[w for w,n in counts.most_common(35) if n>=2]
 # Keep useful multiword queries; combine learned tokens with domain terms.
 terms=list(BASE_TERMS)
 for w in learned:
  if len(terms)>=60: break
  if w not in ("http","https","www","com") and len(w)>=4: terms.append("\""+w+"\" IPTV playlist")
 return terms, learned

def rotating_terms(terms, state, key, count):
 if not terms: return []
 start=int(state.get(key,0)) % len(terms)
 chosen=[terms[(start+i)%len(terms)] for i in range(min(count,len(terms)))]
 state[key]=(start+len(chosen))%len(terms)
 return chosen

def discover_github(rs, terms, state):
 used=0
 for term in rotating_terms(terms,state,"github_cursor",8):
  d=request("https://api.github.com/search/repositories",{"q":term+" in:name,description,readme","sort":"updated","order":"desc","per_page":30,"page":1})
  used+=1
  if not isinstance(d,dict): continue
  for x in d.get("items",[]):
   add_repo(rs,"github",x.get("full_name",""),x.get("html_url",""),x.get("default_branch","main"),x.get("description",""),term)
 print("GITHUB_SEARCH_QUERIES",used)

def discover_gitlab(rs, terms, state):
 for term in rotating_terms(terms,state,"gitlab_cursor",5):
  d=request("https://gitlab.com/api/v4/projects",{"search":term,"visibility":"public","simple":"true","order_by":"last_activity_at","per_page":30,"page":1})
  if isinstance(d,list):
   for x in d: add_repo(rs,"gitlab",x.get("path_with_namespace",""),x.get("web_url",""),x.get("default_branch") or "main",x.get("description",""),term)

def discover_codeberg(rs, terms, state):
 for term in rotating_terms(terms,state,"codeberg_cursor",4):
  d=request("https://codeberg.org/api/v1/repos/search",{"q":term,"limit":30,"page":1})
  if isinstance(d,dict):
   for x in d.get("data",[]): add_repo(rs,"codeberg",x.get("full_name",""),x.get("html_url",""),x.get("default_branch") or "main",x.get("description",""),term)

def discover_bitbucket(rs, terms, state):
 # Bitbucket Cloud repository listing is workspace-scoped; global search returns 404.
 workspaces=sorted({x["full_name"].split("/",1)[0] for x in rs["repositories"]
                    if x.get("host")=="bitbucket" and "/" in x.get("full_name","")})
 if not workspaces:
  print("BITBUCKET_SEARCH_SKIPPED","no_seeded_workspace_global_search_not_supported")
  return
 selected=rotating_terms(terms,state,"bitbucket_cursor",2)
 for workspace in workspaces[:5]:
  for term in selected:
   clean=term.replace('"',"")
   q='name~"'+clean+'" OR description~"'+clean+'"'
   d=request("https://api.bitbucket.org/2.0/repositories/"+quote(workspace,safe=""),{"q":q,"pagelen":20,"sort":"-updated_on"})
   if isinstance(d,dict):
    for x in d.get("values",[]):
     add_repo(rs,"bitbucket",x.get("full_name",""),x.get("links",{}).get("html",{}).get("href",""),(x.get("mainbranch") or {}).get("name","main"),x.get("description",""),term)

def tree_files(repo):
 host=repo["host"]; full=repo["full_name"]; branch=repo.get("default_branch") or "main"; out=[]
 if host=="github":
  owner,name=full.split("/",1); b=quote(branch,safe="")
  d=request("https://api.github.com/repos/"+owner+"/"+name+"/git/trees/"+b,{"recursive":"1"})
  entries=d.get("tree",[]) if isinstance(d,dict) else []
  for x in entries:
   p=x.get("path",""); typ=x.get("type")
   if typ=="blob" and p.lower().endswith(PLAYLIST_EXT+DOC_EXT): out.append({"path":p,"url":"https://raw.githubusercontent.com/"+owner+"/"+name+"/"+b+"/"+quote(p,safe="/")})
 elif host=="gitlab":
  proj=quote(full,safe="")
  for page in range(1,8):
   d=request("https://gitlab.com/api/v4/projects/"+proj+"/repository/tree",{"ref":branch,"recursive":"true","per_page":100,"page":page})
   if not isinstance(d,list) or not d: break
   for x in d:
    p=x.get("path","")
    if x.get("type")=="blob" and p.lower().endswith(PLAYLIST_EXT+DOC_EXT):
     out.append({"path":p,"url":"https://gitlab.com/"+full+"/-/raw/"+quote(branch,safe="")+"/"+quote(p,safe="/")})
 elif host=="codeberg":
  owner,name=full.split("/",1); b=quote(branch,safe="")
  d=request("https://codeberg.org/api/v1/repos/"+owner+"/"+name+"/git/trees/"+b,{"recursive":"true"})
  for x in (d.get("tree",[]) if isinstance(d,dict) else []):
   p=x.get("path","")
   if x.get("type")=="blob" and p.lower().endswith(PLAYLIST_EXT+DOC_EXT):
    out.append({"path":p,"url":"https://codeberg.org/"+owner+"/"+name+"/raw/branch/"+b+"/"+quote(p,safe="/")})
 elif host=="bitbucket":
  workspace,slug=full.split("/",1); b=quote(branch,safe="")
  next_url="https://api.bitbucket.org/2.0/repositories/"+workspace+"/"+slug+"/src/"+b+"/"
  for _ in range(8):
   d=request(next_url,{"pagelen":100} if "?" not in next_url else None)
   if not isinstance(d,dict): break
   for x in d.get("values",[]):
    p=x.get("path","")
    if x.get("type")=="commit_file" and p.lower().endswith(PLAYLIST_EXT+DOC_EXT):
     out.append({"path":p,"url":"https://bitbucket.org/"+workspace+"/"+slug+"/raw/"+b+"/"+quote(p,safe="/")})
   next_url=d.get("next")
   if not next_url: break
 return out[:MAX_FILES_PER_REPO]

def safe_url(u):
 u=u.strip().rstrip("),.;]}")
 try:
  p=urlparse(u)
  if p.scheme not in ("http","https") or not p.hostname or p.username or p.password: return False,"invalid_or_credentials"
  h=p.hostname.lower()
  if h=="localhost" or h.endswith(".local"): return False,"local_host"
  try:
   ip=ipaddress.ip_address(h)
   if ip.is_private or ip.is_loopback or ip.is_link_local or ip.is_reserved: return False,"private_ip"
  except ValueError: pass
  if len(u)>4096: return False,"url_too_long"
  if any(SECRET_KEY.search(k) for k,v in parse_qsl(p.query,keep_blank_values=True)): return False,"secret_parameter"
  if re.search(r"(token|auth|sig|signature|expires|exp)=.{8,}",p.query,re.I): return False,"possibly_ephemeral"
  return True,""
 except Exception: return False,"malformed_url"

def redact(u):
 p=urlparse(u); return p.scheme+"://"+p.netloc+p.path+("? [REDACTED]" if p.query else "")

def add_keyword(store, value, source):
 for w in words(value):
  if w in ("http","https","www","com"): continue
  store["_counts"][w]+=1
  store["_examples"].setdefault(w,[])
  if source not in store["_examples"][w] and len(store["_examples"][w])<5: store["_examples"][w].append(source)

def add_quarantine(qs, item):
 # Keep quarantine deduplicated across repeated repository scans.
 qid=item.get("id") or hashlib.sha256(json.dumps(item,sort_keys=True).encode()).hexdigest()
 item["id"]=qid
 idx=qs["_index"].get(qid)
 if idx is None:
  qs["_index"][qid]=len(qs["items"])
  qs["items"].append(item)
 else:
  qs["items"][idx].update(item)

def scan(repo, f, fs, ss, qs, ks):
 global NEW_STREAMS_THIS_RUN
 path=f["path"]; fid=hashlib.sha256((repo["id"]+":"+path).encode()).hexdigest()
 obj={"id":fid,"repository_id":repo["id"],"host":repo["host"],"repository":repo["full_name"],"path":path,"url":f["url"],"last_seen":now(),"status":"indexed"}
 if fid in fs["_index"]: fs["playlist_files"][fs["_index"][fid]].update(obj)
 else: fs["_index"][fid]=len(fs["playlist_files"]); fs["playlist_files"].append(obj)
 add_keyword(ks,path,repo["full_name"])
 if ADULT.search(path) or ADULT.search(repo["full_name"]):
  add_quarantine(qs,{"id":fid,"reason":"adult_or_restricted_path","source":obj,"checked_at":now()}); return
 body=request(f["url"],raw=True)
 if body is None: return
 label=""
 for line in body.splitlines():
  line=line.strip()
  if line.startswith("#EXTINF"): label=line[:1000]; add_keyword(ks,label,repo["full_name"]); continue
  if not line or line.startswith("#"): continue
  # Also accept URLs embedded in JSON/docs, not just a bare M3U line.
  for raw in URL_RE.findall(line):
   ok,reason=safe_url(raw)
   if ADULT.search(label+" "+path+" "+raw):
    add_quarantine(qs,{"id":hashlib.sha256(raw.encode()).hexdigest(),"reason":"adult_metadata","url":redact(raw),"repository":repo["full_name"],"file":path,"checked_at":now()}); continue
   if not ok:
    add_quarantine(qs,{"id":hashlib.sha256(raw.encode()).hexdigest(),"reason":reason,"url":redact(raw),"repository":repo["full_name"],"file":path,"checked_at":now()}); continue
   sid=hashlib.sha256(raw.encode()).hexdigest()
   if sid in ss["_index"]: ss["streams"][ss["_index"][sid]]["last_seen"]=now()
   elif NEW_STREAMS_THIS_RUN < MAX_NEW_STREAMS_PER_RUN:
    NEW_STREAMS_THIS_RUN += 1
    ss["_index"][sid]=len(ss["streams"])
    ss["streams"].append({"id":sid,"url":raw,"repository_id":repo["id"],"repository":repo["full_name"],"host":repo["host"],"playlist_file":path,"extinf":label,"first_seen":now(),"last_seen":now(),"review_status":"unverified","playback_tested":False,"rights_verified":False,"country_hint":repo.get("country_hint","")})
  label=""

def main():
 DATA.mkdir(exist_ok=True)
 rs=load("repositories.json","repositories"); fs=load("playlist_files.json","playlist_files")
 ss=load("streams_unverified.json","streams"); qs=load("quarantine.json","items")
 ks={"schema_version":1,"keywords":[],"_counts":Counter(),"_examples":{}}
 for o,k in ((rs,"repositories"),(fs,"playlist_files"),(ss,"streams"),(qs,"items")):
  o["_index"]={x["id"]:i for i,x in enumerate(o[k]) if x.get("id")}
 add_seed_repositories(rs)
 before_discovery_ids={x["id"] for x in rs["repositories"]}
 terms,learned=learn_terms(rs,fs,ss)
 print("LEARNED_KEYWORDS",",".join(learned[:35]))
 print("DISCOVERY_TERMS",len(terms))
 state_path=DATA/"search_state.json"
 try: state=json.loads(state_path.read_text(encoding="utf-8"))
 except Exception: state={"schema_version":1}
 discover_github(rs,terms,state); discover_gitlab(rs,terms,state); discover_codeberg(rs,terms,state); discover_bitbucket(rs,terms,state)
 new_repo_ids={x["id"] for x in rs["repositories"] if x["id"] not in before_discovery_ids}
 save("search_state.json",state)
 # Prioritize unscanned non-seed candidates so new discoveries are inspected promptly.
 repos=sorted(rs["repositories"],key=lambda x:(bool(x.get("last_scanned")),bool(x.get("seed_source")),x.get("last_scanned") or x.get("first_seen","")))[:MAX_REPOS_TO_SCAN]
 print("REPOSITORY_DATABASE",len(rs["repositories"]),"SCANNING_THIS_RUN",len(repos))
 for n,repo in enumerate(repos,1):
  try:
   files=tree_files(repo)
   for f in files: scan(repo,f,fs,ss,qs,ks)
   repo["last_scanned"]=now(); repo["scan_status"]="scanned"
   playlist_count=sum(1 for z in files if z["path"].lower().endswith(PLAYLIST_EXT))
   repo["playlist_file_count"]=playlist_count; repo["indexed_file_count"]=len(files)
   repo["discovery_status"]="playlist_found" if playlist_count else ("docs_only" if files else "no_playlist_found")
   repo.pop("last_error",None)
  except Exception as e:
   repo["scan_status"]="error"; repo["last_error"]=str(e)[:250]
  if n%10==0: print("SCAN_PROGRESS",n,"/",len(repos))
 # Save learned terms with frequency and example repository provenance.
 ks["keywords"]=[{"keyword":w,"count":ks["_counts"][w],"examples":ks["_examples"][w]} for w in sorted(ks["_counts"],key=lambda z:ks["_counts"][z],reverse=True)[:500]]
 for o in (rs,fs,ss,qs): o.pop("_index",None)
 ks.pop("_counts",None); ks.pop("_examples",None)
 save("repositories.json",rs); save("playlist_files.json",fs); save("streams_unverified.json",ss); save("quarantine.json",qs); save("learned_keywords.json",ks)
 new_repo_count=len(new_repo_ids)
 seed_count=sum(1 for x in rs["repositories"] if x.get("seed_source"))
 content_verified=sum(1 for x in rs["repositories"] if x.get("discovery_status")=="playlist_found")
 report={"generated_at":now(),"repository_total":len(rs["repositories"]),"seed_repositories":seed_count,
  "new_repositories_this_run":new_repo_count,"new_non_seed_total":len(rs["repositories"])-seed_count,
  "repositories_with_playlist_evidence":content_verified,"repositories_scanned_this_run":len(repos),
  "playlist_files_total":len(fs["playlist_files"]),"unverified_streams_total":len(ss["streams"]),
  "quarantine_total":len(qs["items"]),"learned_keywords_total":len(ks["keywords"]),
  "active_publication":False,"note":"Repository search results are candidates until playlist-file evidence is found."}
 save("discovery_report.json",report)
 print("DISCOVERY_REPORT",json.dumps(report,ensure_ascii=False))
 print("DISCOVERY_COMPLETE","repositories",len(rs["repositories"]),"playlist_files",len(fs["playlist_files"]),"unverified_streams",len(ss["streams"]),"quarantine",len(qs["items"]),"learned_keywords",len(ks["keywords"]))
 print("SAFETY: nothing is auto-published to PlayON Active.")
if __name__=="__main__": main()
