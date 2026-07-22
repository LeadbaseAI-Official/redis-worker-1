import os
import time
import json
import base64
import re
import subprocess
import uvicorn
import threading
import requests
import datetime
from typing import Optional, Dict, Any
from pathlib import Path
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from github import Github, Auth
from github.GithubException import UnknownObjectException

# Connect to Redis with an in-memory dictionary fallback
try:
    import redis
    redis_client = redis.Redis(host="localhost", port=6379, db=0, decode_responses=True)
    redis_client.ping()
    print("[Redis] Connected successfully to local Redis instance on port 6379.", flush=True)
    REDIS_AVAILABLE = True
except Exception as e:
    print(f"[Redis] Local Redis not available: {e}. Falling back to in-memory dictionary storage.", flush=True)
    REDIS_AVAILABLE = False
    in_memory_db: Dict[str, str] = {}

app: FastAPI = FastAPI(title="Redis State Worker / Broadcast Handoff Node")
tunnel_process: Optional[subprocess.Popen] = None
MY_TUNNEL_URL: Optional[str] = None

class StateItem(BaseModel):
    key: str
    value: str

# Standardized logging helper: [HH:MM:SS | DD] [tag] : msg
def log_message(tag: str, msg: str) -> None:
    from datetime import datetime as dt, timezone, timedelta
    ist_now = dt.now(timezone.utc) + timedelta(hours=5, minutes=30)
    now_str = ist_now.strftime("%H:%M:%S")
    day_str = ist_now.strftime("%d")
    print(f"[{now_str} | {day_str}] [{tag}] : {msg}", flush=True)

# ---------------------------------------------------------------------------
# Cloudflare Tunnel Manager
# ---------------------------------------------------------------------------
def start_cloudflare_tunnel() -> Optional[str]:
    global tunnel_process
    cmd: str = "./cloudflared" if os.path.exists("./cloudflared") else "cloudflared"
    
    try:
        subprocess.run([cmd, "--version"], capture_output=True, check=True)
    except Exception as e:
        log_message("system", f"cloudflared binary not found or not working: {e}. Running without tunnel.")
        return None

    log_message("system", f"Starting cloudflared tunnel using: {cmd}")
    try:
        log_file = open("tunnel.log", "w")
        tunnel_process = subprocess.Popen(
            [cmd, "tunnel", "--url", "http://localhost:8000"],
            stdout=log_file,
            stderr=subprocess.STDOUT
        )
        
        url: Optional[str] = None
        for i in range(15):
            time.sleep(1)
            if os.path.exists("tunnel.log"):
                with open("tunnel.log", "r") as f:
                    content: str = f.read()
                    match = re.search(r"https://[a-zA-Z0-9-]+\.trycloudflare\.com", content)
                    if match:
                        url = match.group(0)
                        break
        log_file.close()
        return url
    except Exception as ex:
        log_message("system", f"Failed to start cloudflared tunnel process: {ex}")
        return None

SUPERKEY = "redis-worker"

# ---------------------------------------------------------------------------
# GitHub DNS Updater (Via Cloudflare Worker)
# ---------------------------------------------------------------------------
def update_github_dns(pat: str, org: str, public_url: str, repo_name: str) -> None:
    max_attempts: int = 5
    dns_key = f"{SUPERKEY}/{repo_name}"
    log_message("system", f"Updating DNS registry via Cloudflare Worker... Key: {dns_key}")
    
    for attempt in range(1, max_attempts + 1):
        try:
            payload = {"key": dns_key, "value": public_url}
            res = requests.post("https://dns-manager.aakashmishra2050880.workers.dev/update", json=payload, timeout=10)
            if res.status_code == 200:
                log_message("system", f"DNS updated successfully for key '{dns_key}' with URL {public_url}")
                return
            else:
                log_message("system", f"CF Worker returned status code {res.status_code}: {res.text}")
        except Exception as e:
            import random
            log_message("system", f"Error updating DNS (attempt {attempt}/{max_attempts}): {e}")
            time.sleep(random.uniform(2.0, 5.0))

# ---------------------------------------------------------------------------
# Broadcast Sync Logic (Via Public Raw Registry Fetch)
# ---------------------------------------------------------------------------
def broadcast_global_update(client_id: str, state_bytes_base64: str) -> None:
    org: str = os.getenv("GITHUB_ORG", "LeadbaseAI-Official")
    log_message("system", f"Initiating sync for client {client_id} to all runners...")
    try:
        res_dns = requests.get(f"https://raw.githubusercontent.com/{org}/dns/main/config.json", timeout=10)
        if res_dns.status_code != 200:
            log_message("system", f"Failed to fetch DNS registry from GitHub raw (Code: {res_dns.status_code})")
            return
            
        config_data = res_dns.json()
        
        targets = []
        for category, sub_dict in config_data.items():
            if category in ("standby-server", "redis-worker", "kv-worker", "standby", "redis"):
                continue
            if isinstance(sub_dict, dict):
                for runner_name, url in sub_dict.items():
                    if url and url.startswith("https://"):
                        targets.append((runner_name, url))
                        
        payload = {
            "client_id": client_id,
            "state_bytes_base64": state_bytes_base64
        }
        
        for name, url in targets:
            try:
                res = requests.post(f"{url.rstrip('/')}/v1/global-update", json=payload, timeout=10)
                if res.status_code == 200:
                    log_message("system", f"Successfully synced client cache to {name}")
                else:
                    log_message("system", f"Failed to sync to {name} (Returned {res.status_code})")
            except Exception as target_err:
                log_message("system", f"Error syncing to runner {name}: {target_err}")
    except Exception as e:
        log_message("system", f"Failed to resolve target runners: {e}")

def trigger_self_workflow(pat: str, org: str, repo_name: str) -> None:
    log_message("system", f"Triggering self workflow dispatch for repository {repo_name}...")
    try:
        auth_obj: Auth.Token = Auth.Token(pat)
        g: Github = Github(auth=auth_obj)
        repo = g.get_repo(f"{org}/{repo_name}")
        default_branch: str = repo.default_branch
        
        wf = repo.get_workflow("workflow.yml")
        wf.create_dispatch(default_branch)
        log_message("system", "Self workflow dispatch triggered successfully.")
    except Exception as e:
        log_message("system", f"Failed to trigger self workflow: {e}")

def shutdown_timer(pat: str, org: str, repo_name: str, duration_hours: float) -> None:
    duration_seconds: float = duration_hours * 3600
    
    # Trigger replica boot 15 minutes before shutdown
    sync_lead_time = 15 * 60
    sleep_first = max(0.0, duration_seconds - sync_lead_time)
    
    log_message("system", f"Graceful shutdown timer started: Server will run for {duration_hours} hours. Handoff in {sleep_first / 60:.1f} minutes.")
    time.sleep(sleep_first)
    
    # Determine peer replica name (e.g. if I am redis-worker-1, peer is redis-replica-1)
    peer_name = "redis-replica-1" if repo_name == "redis-worker-1" else "redis-worker-1"
    
    # Trigger peer workflow dispatch
    if pat and repo_name != "test":
        trigger_self_workflow(pat, org, peer_name)
        
    log_message("system", f"Waiting remaining 15 minutes for peer replica {peer_name} to boot and pull states...")
    time.sleep(sync_lead_time)
    
    log_message("system", "Timer expired. Initiating graceful shutdown...")
    time.sleep(5)
    
    global tunnel_process
    if tunnel_process:
        try:
            tunnel_process.terminate()
        except Exception:
            pass
        
    log_message("system", "Exiting server process gracefully with code 0.")
    os._exit(0)

# ---------------------------------------------------------------------------
# Startup State Recovery (From Peer Replica)
# ---------------------------------------------------------------------------
def recover_database_from_peer(org: str, repo_name: str) -> None:
    peer_name = "redis-replica-1" if repo_name == "redis-worker-1" else "redis-worker-1"
    log_message("system", f"Attempting database state recovery from peer: {peer_name}")
    try:
        res_dns = requests.get(f"https://raw.githubusercontent.com/{org}/dns/main/config.json", timeout=10)
        if res_dns.status_code != 200:
            log_message("system", f"Failed to read DNS config for peer recovery (Code: {res_dns.status_code})")
            return
            
        config_data = res_dns.json()
        peer_url = config_data.get("redis-worker", {}).get(peer_name)
        
        if not peer_url:
            log_message("system", f"No DNS URL registered for peer {peer_name}. Assuming fresh start.")
            return
            
        res = requests.get(f"{peer_url.rstrip('/')}/v1/get-all-states", timeout=30)
        if res.status_code == 200:
            data = res.json()
            restored_count = 0
            for key, val in data.items():
                if REDIS_AVAILABLE:
                    redis_client.set(key, val)
                else:
                    in_memory_db[key] = val
                restored_count += 1
            log_message("system", f"Successfully restored {restored_count} keys from peer {peer_name}")
        else:
            log_message("system", f"Peer returned status code {res.status_code}. Running clean boot.")
    except Exception as e:
        log_message("system", f"Warning: Failed to recover state from peer {peer_name}: {e}")

# ---------------------------------------------------------------------------
# Startup Event
# ---------------------------------------------------------------------------
@app.on_event("startup")
def startup_event() -> None:
    global MY_TUNNEL_URL
    
    pat: str = os.getenv("GITHUB_PAT", "")
    org: str = os.getenv("GITHUB_ORG", "LeadbaseAI-Official")
    repo_full: str = os.getenv("GITHUB_REPOSITORY", "")
    repo_name: str = repo_full.split("/")[-1] if "/" in repo_full else "test"

    # 1. Recover DB from active peer replica
    if repo_name != "test":
        recover_database_from_peer(org, repo_name)

    # Start the shutdown timer thread
    duration_str: str = os.getenv("RUN_DURATION_HOURS", "4.0")
    try:
        duration_hours: float = float(duration_str)
    except ValueError:
        duration_hours = 4.0

    t: threading.Thread = threading.Thread(
        target=shutdown_timer,
        args=(pat, org, repo_name, duration_hours),
        daemon=True
    )
    t.start()

    # Start Cloudflare Quick Tunnel
    MY_TUNNEL_URL = start_cloudflare_tunnel()
    if MY_TUNNEL_URL:
        log_message("system", f"REDIS STATE WORKER TUNNEL ESTABLISHED SUCCESSFULLY! Address: {MY_TUNNEL_URL}")
        
        # Register itself under both its unique slot AND the 'active' slot
        if pat:
            update_github_dns(pat, org, MY_TUNNEL_URL, repo_name)
            update_github_dns(pat, org, MY_TUNNEL_URL, "active")
    else:
        log_message("system", "Running redis worker without public tunnel.")

# ---------------------------------------------------------------------------
# Redis API Endpoints
# ---------------------------------------------------------------------------
@app.post("/add")
def add_state(item: StateItem) -> Dict[str, Any]:
    if REDIS_AVAILABLE:
        redis_client.set(item.key, item.value)
    else:
        in_memory_db[item.key] = item.value
        
    if item.key.startswith("global:"):
        client_id = item.key.replace("global:", "", 1)
        t = threading.Thread(target=broadcast_global_update, args=(client_id, item.value), daemon=True)
        t.start()
        
    return {"status": "success", "key": item.key}

@app.post("/update")
def update_state(item: StateItem) -> Dict[str, Any]:
    return add_state(item)

@app.get("/get")
def get_state(key: str) -> Dict[str, Any]:
    if REDIS_AVAILABLE:
        val = redis_client.get(key)
    else:
        val = in_memory_db.get(key)
        
    if val is None:
        raise HTTPException(status_code=404, detail="Key not found.")
    return {"key": key, "value": val}

@app.get("/v1/get-all-states")
def get_all_states() -> Dict[str, str]:
    """
    Exposes the complete database keys mapping for main-replica state replication transfers.
    """
    if REDIS_AVAILABLE:
        keys_dict = {}
        for key in redis_client.scan_iter("*"):
            val = redis_client.get(key)
            if val:
                keys_dict[key] = val
        return keys_dict
    else:
        return in_memory_db

@app.get("/v1/get-all-global-states")
def get_all_global_states() -> Dict[str, str]:
    """
    Filters and returns only client global configuration context states to reduce bandwidth.
    """
    if REDIS_AVAILABLE:
        keys_dict = {}
        for key in redis_client.scan_iter("global:*"):
            val = redis_client.get(key)
            if val:
                keys_dict[key] = val
        return keys_dict
    else:
        global_dict = {k: v for k, v in in_memory_db.items() if k.startswith("global:")}
        return global_dict

@app.delete("/delete")
def delete_state(key: str) -> Dict[str, Any]:
    """
    On-Demand Clear: Removes a single stored key-value pair from the database.
    """
    if REDIS_AVAILABLE:
        deleted = redis_client.delete(key)
        exists = (deleted > 0)
    else:
        exists = (key in in_memory_db)
        if exists:
            del in_memory_db[key]
            
    if not exists:
        raise HTTPException(status_code=404, detail="Key not found.")
    return {"status": "success", "key": key}

@app.post("/v1/clear")
def clear_all_states() -> Dict[str, Any]:
    """
    Bulk Clear: Clears/flushes all state keys from the Redis database or in-memory dictionary.
    """
    if REDIS_AVAILABLE:
        redis_client.flushdb()
    else:
        in_memory_db.clear()
    log_message("system", "Successfully cleared all state keys from Redis database.")
    return {"status": "success", "message": "All states cleared successfully."}



if __name__ == "__main__":
    uvicorn.run("server:app", host="0.0.0.0", port=8000, reload=False, access_log=False)
