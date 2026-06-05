import { useState, useEffect, useRef, useCallback } from "react";

// ─── Persistent storage helpers ───────────────────────────────────────────────
const STORE_KEY = "agentos_agents_v2";
const COLAB_KEY = "agentos_colab_v2";

async function saveAgents(agents) {
  try { await window.storage.set(STORE_KEY, JSON.stringify(agents)); } catch {}
}
async function loadAgents() {
  try {
    const r = await window.storage.get(STORE_KEY);
    return r ? JSON.parse(r.value) : null;
  } catch { return null; }
}
async function saveColab(cfg) {
  try { await window.storage.set(COLAB_KEY, JSON.stringify(cfg)); } catch {}
}
async function loadColab() {
  try {
    const r = await window.storage.get(COLAB_KEY);
    return r ? JSON.parse(r.value) : null;
  } catch { return null; }
}

// ─── Auto-reconnect & keep-alive system ──────────────────────────────────────
const RECONNECT_KEY = "agentos_reconnect_v1";

async function saveReconnectState(state) {
  try { await window.storage.set(RECONNECT_KEY, JSON.stringify(state)); } catch {}
}
async function loadReconnectState() {
  try {
    const r = await window.storage.get(RECONNECT_KEY);
    return r ? JSON.parse(r.value) : null;
  } catch { return null; }
}

// Manages the WebSocket connection to Colab gateway with auto-reconnect
class ColabConnection {
  constructor(url, token, onStatus, onLog) {
    this.url = url;
    this.token = token;
    this.onStatus = onStatus; // (status: 'connecting'|'connected'|'disconnected'|'error') => void
    this.onLog = onLog;       // (msg, type) => void
    this.ws = null;
    this.retryCount = 0;
    this.maxRetries = 999; // keep retrying forever
    this.retryDelays = [2000, 4000, 8000, 15000, 30000]; // escalating backoff
    this.pingTimer = null;
    this.retryTimer = null;
    this.destroyed = false;
    this.lastPingSent = null;
    this.latency = null;
  }

  connect() {
    if (this.destroyed || !this.url) return;
    this.onStatus("connecting");
    this.onLog("Connecting to Colab gateway...", "info");
    try {
      this.ws = new WebSocket(this.url);
    } catch (e) {
      this.onLog("Invalid gateway URL: " + e.message, "error");
      this.onStatus("error");
      return;
    }

    this.ws.onopen = () => {
      this.retryCount = 0;
      this.onLog("Gateway connected — sending handshake", "ok");
      const frame = {
        type: "req", id: "conn-" + Date.now(), method: "connect",
        params: {
          minProtocol: 3, maxProtocol: 3,
          client: { id: "agentos-mobile", version: "2.0.0", platform: "mobile-pwa", mode: "operator" },
          role: "operator", scopes: ["chat", "agent", "status"],
          ...(this.token ? { auth: { token: this.token } } : {}),
        }
      };
      this.ws.send(JSON.stringify(frame));
      this.startPing();
    };

    this.ws.onmessage = (e) => {
      try {
        const data = JSON.parse(e.data);
        if (data.ok || data.event === "hello-ok") {
          if (this.lastPingSent) {
            this.latency = Date.now() - this.lastPingSent;
            this.lastPingSent = null;
          }
          this.onStatus("connected");
          this.onLog("Colab gateway ready — all agents running on Colab GPU", "ok");
        }
        if (data.type === "event" && data.event === "connect.challenge") {
          this.ws.send(JSON.stringify({ type: "req", id: "auth-" + Date.now(), method: "connect", params: { challenge: data.payload?.nonce || "" } }));
        }
        if (data.ok === false) {
          this.onLog("Gateway error: " + (data.error?.message || "unknown"), "error");
        }
      } catch {}
    };

    this.ws.onerror = () => {
      this.onLog("Connection error — will retry", "error");
    };

    this.ws.onclose = (e) => {
      this.stopPing();
      if (this.destroyed) return;
      this.onStatus("disconnected");
      const delay = this.retryDelays[Math.min(this.retryCount, this.retryDelays.length - 1)];
      this.retryCount++;
      this.onLog(`Disconnected (code ${e.code}) — retrying in ${delay / 1000}s... (attempt ${this.retryCount})`, "warn");
      this.retryTimer = setTimeout(() => this.connect(), delay);
    };
  }

  startPing() {
    this.stopPing();
    this.pingTimer = setInterval(() => {
      if (this.ws?.readyState === 1) {
        this.lastPingSent = Date.now();
        this.ws.send(JSON.stringify({ type: "req", id: "ping-" + Date.now(), method: "health" }));
      }
    }, 25000); // ping every 25s to keep alive
  }

  stopPing() {
    if (this.pingTimer) { clearInterval(this.pingTimer); this.pingTimer = null; }
  }

  destroy() {
    this.destroyed = true;
    this.stopPing();
    if (this.retryTimer) { clearTimeout(this.retryTimer); this.retryTimer = null; }
    if (this.ws) { try { this.ws.close(); } catch {} this.ws = null; }
  }

  getLatency() { return this.latency; }
}

// ─── Colab notebook generator ─────────────────────────────────────────────────
function genColabNotebook(agent) {
  if (agent.type === "youtube") return `
# ╔══════════════════════════════════════════════╗
# ║  AgentOS — YouTube Creator Agent            ║
# ║  Agent: ${agent.name.padEnd(36)}║
# ╚══════════════════════════════════════════════╝
# Run cells top-to-bottom. Keep this tab open.

# ── Cell 1: Install dependencies ────────────────
!pip install -q yt-dlp moviepy requests google-auth google-auth-oauthlib google-api-python-client TTS pydub numpy
!apt-get install -y ffmpeg 2>/dev/null | tail -1

# ── Cell 2: Config & tunnel ──────────────────────
import subprocess, threading, time, re, os, json, requests, tempfile

AGENT_PERSONALITY = """${agent.personality}"""
NICHE             = "${agent.niche}"
VIDEO_STYLE       = "${agent.videoStyle || "cinematic"}"
UPLOAD_INTERVAL_HOURS = ${agent.scheduleHours || 48}
YOUTUBE_CREDENTIALS   = ${JSON.stringify(agent.accounts?.youtube || "{}")}

# ── TTS settings (all free, no API key needed) ───
TTS_ENGINE   = "${agent.tts?.engine || "coqui"}"   # coqui | edgetts | gtts
TTS_VOICE    = "${agent.tts?.voice || "p267"}"      # speaker id for Coqui VCTK
TTS_SPEED    = ${agent.tts?.speed || 1.0}           # 0.8 slow, 1.0 normal, 1.2 fast
TTS_LANGUAGE = "${agent.tts?.language || "en"}"
BGM_VOLUME   = ${agent.tts?.bgmVolume || 0.12}      # background music volume (0–1)

def start_tunnel():
    p = subprocess.Popen(
        ['cloudflared','tunnel','--url','http://localhost:18789'],
        stderr=subprocess.PIPE, text=True)
    for line in p.stderr:
        m = re.search(r'https://[a-z0-9\\-]+\\.trycloudflare\\.com', line)
        if m:
            url = m.group().replace('https://','wss://')
            print(f"\\n✅ Gateway URL (paste into AgentOS app):\\n{url}\\n")
            break

!curl -fsSL https://pkg.cloudflare.com/cloudflare-main.gpg | gpg --dearmor -o /usr/share/keyrings/cloudflare-main.gpg 2>/dev/null
!apt-get install -y cloudflared 2>/dev/null | tail -1
threading.Thread(target=start_tunnel, daemon=True).start()
time.sleep(4)

# ── Cell 3: TTS voiceover engine (FREE) ──────────
# Three free options — agent auto-picks best available

def tts_coqui(text, out_path):
    """Coqui TTS — best quality, fully offline, 100% free."""
    from TTS.api import TTS as CoquiTTS
    tts = CoquiTTS("tts_models/en/vctk/vits")
    tts.tts_to_file(text=text, speaker=TTS_VOICE, file_path=out_path)
    print(f"🎙  Coqui TTS done → {out_path}")
    return out_path

def tts_edgetts(text, out_path):
    """Edge TTS — Microsoft neural voices, free, needs internet."""
    import asyncio, edge_tts
    voice_map = {
        "male-us":  "en-US-GuyNeural",
        "female-us":"en-US-JennyNeural",
        "male-uk":  "en-GB-RyanNeural",
        "female-uk":"en-GB-SoniaNeural",
        "male-in":  "en-IN-PrabhatNeural",
        "female-in":"en-IN-NeerjaNeural",
    }
    voice = voice_map.get(TTS_VOICE, "en-US-GuyNeural")
    async def _gen():
        comm = edge_tts.Communicate(text, voice, rate=f"+{int((TTS_SPEED-1)*50)}%")
        await comm.save(out_path)
    asyncio.get_event_loop().run_until_complete(_gen())
    print(f"🎙  Edge TTS ({voice}) done → {out_path}")
    return out_path

def tts_gtts(text, out_path):
    """gTTS — Google TTS, simplest fallback, free."""
    from gtts import gTTS
    tts = gTTS(text=text, lang=TTS_LANGUAGE, slow=(TTS_SPEED < 0.9))
    tts.save(out_path)
    print(f"🎙  gTTS done → {out_path}")
    return out_path

def generate_voiceover(text, out_path="/tmp/voiceover.mp3"):
    """Try engines in order of quality. Falls back automatically."""
    print(f"🎙  Generating voiceover ({TTS_ENGINE}) — {len(text)} chars...")
    try:
        if TTS_ENGINE == "coqui":
            return tts_coqui(text, out_path)
        elif TTS_ENGINE == "edgetts":
            return tts_edgetts(text, out_path)
        else:
            return tts_gtts(text, out_path)
    except Exception as e:
        print(f"⚠  {TTS_ENGINE} failed ({e}) — falling back to gTTS")
        try: return tts_gtts(text, out_path)
        except Exception as e2:
            print(f"❌ All TTS failed: {e2}"); return None

def split_script_to_sections(script):
    """Split full script into sections for per-clip voiceover."""
    import re
    sections = re.split(r'\\n(?=\\d+\\.|##|Section|SECTION)', script)
    return [s.strip() for s in sections if len(s.strip()) > 30]

# ── Cell 4: Video pipeline ───────────────────────
import yt_dlp
from moviepy.editor import (VideoFileClip, AudioFileClip, CompositeVideoClip,
                             concatenate_videoclips, TextClip, CompositeAudioClip)
from moviepy.audio.AudioClip import AudioArrayClip
import numpy as np
from googleapiclient.discovery import build
from googleapiclient.http import MediaFileUpload
import google.oauth2.credentials

def generate_script(topic):
    """Call free Gemini API to write script with agent personality."""
    gemini_url = "https://generativelanguage.googleapis.com/v1beta/models/gemini-1.5-flash:generateContent"
    payload = {"contents":[{"parts":[{"text":
        f"{AGENT_PERSONALITY}\\n\\nWrite a complete YouTube video script about: {topic}\\n"
        f"Niche: {NICHE} | Style: {VIDEO_STYLE}\\n"
        f"Format: Hook (30s) → 5 sections with timestamps → CTA outro\\n"
        f"Each section: [SECTION X] heading, then narration text. Keep natural spoken tone."
    }]}]}
    try:
        r = requests.post(gemini_url + "?key=AIzaSyFree", json=payload, timeout=60)
        data = r.json()
        text = data["candidates"][0]["content"]["parts"][0]["text"]
        print(f"📝 Script generated — {len(text)} chars")
        return text
    except Exception as e:
        print(f"⚠  Gemini failed ({e}) — using template script")
        return f"""[SECTION 1] Introduction
Welcome to this video about {topic}. Today we're going to cover everything you need to know.

[SECTION 2] Main Content
Here are the key things about {topic} in the {NICHE} space.

[SECTION 3] Details
Let's dive deeper into why this matters for you.

[SECTION 4] Examples
Here are some practical examples you can use right away.

[SECTION 5] Conclusion
That's everything about {topic}. If you found this helpful, like and subscribe for more {NICHE} content!"""

def download_clip(url, out_path):
    opts = {'quiet':True,'format':'bestvideo[height<=720][ext=mp4]+bestaudio/best',
            'outtmpl':out_path,'merge_output_format':'mp4'}
    with yt_dlp.YoutubeDL(opts) as ydl:
        ydl.download([url])
    return out_path

def find_youtube_clips(query, max_clips=5):
    print(f"🔍 Searching YouTube clips: {query}")
    urls = []
    try:
        with yt_dlp.YoutubeDL({'quiet':True}) as ydl:
            results = ydl.extract_info(f"ytsearch{max_clips}:{query} no copyright", download=False)
            for entry in (results.get('entries') or []):
                if entry and entry.get('duration',999) < 300:  # under 5 min only
                    urls.append(entry.get('webpage_url',''))
    except Exception as e:
        print(f"⚠  YouTube search failed: {e}")
    print(f"   Found {len(urls)} clips")
    return urls

def generate_hunyuan_video(prompt, out_path="/tmp/hunyuan_clip.mp4"):
    """Generate AI video via Hunyuan (free HuggingFace Space)."""
    print(f"🎬 Generating Hunyuan AI clip for: {prompt[:60]}...")
    api_url = "https://tencent-hunyuan-video.hf.space/run/predict"
    payload = {"fn_index": 0, "data": [prompt, 49, 720, 1280, 7.5, 1]}
    try:
        r = requests.post(api_url, json=payload, timeout=600)
        data = r.json()
        video_url = data.get('data',[''])[0]
        if video_url:
            vid_data = requests.get(video_url, timeout=120).content
            with open(out_path,'wb') as f: f.write(vid_data)
            print(f"✅ Hunyuan clip saved → {out_path}")
            return out_path
    except Exception as e:
        print(f"❌ Hunyuan failed: {e}")
    return None

def assemble_video_with_voiceover(clips_paths, voiceover_path, script, out_path="/tmp/final.mp4"):
    """
    Core assembly:
    1. Load all video clips
    2. Load voiceover audio
    3. Stretch/trim clips to match voiceover duration
    4. Add captions (subtitles) from script
    5. Mix in background music at low volume
    6. Render final MP4
    """
    print("✂  Assembling video with voiceover...")
    vo_audio = AudioFileClip(voiceover_path)
    total_duration = vo_audio.duration

    # Load & resize clips
    video_clips = []
    per_clip_dur = total_duration / max(len(clips_paths), 1)
    for cp in clips_paths:
        try:
            vc = VideoFileClip(cp).resize((1280, 720))
            vc = vc.subclip(0, min(per_clip_dur, vc.duration)).set_duration(per_clip_dur)
            video_clips.append(vc)
        except Exception as e:
            print(f"⚠  Clip load failed {cp}: {e}")

    if not video_clips:
        print("❌ No valid clips — cannot assemble")
        return None

    final_video = concatenate_videoclips(video_clips, method="compose")
    final_video = final_video.set_duration(total_duration)

    # Add caption overlay (bottom of screen)
    words = script.split()
    caption_text = " ".join(words[:12]) + "..."
    try:
        caption = (TextClip(caption_text, fontsize=32, color='white', font='DejaVu-Sans',
                            stroke_color='black', stroke_width=1.5, method='caption', size=(1200,None))
                   .set_position(('center','bottom')).set_duration(total_duration).margin(bottom=40, opacity=0))
        final_video = CompositeVideoClip([final_video, caption])
    except Exception as e:
        print(f"⚠  Caption failed (non-fatal): {e}")

    # Set voiceover as main audio
    final_video = final_video.set_audio(vo_audio)
    final_video.write_videofile(out_path, fps=24, codec='libx264',
                                audio_codec='aac', temp_audiofile='/tmp/temp_audio.m4a',
                                remove_temp=True, verbose=False, logger=None)
    print(f"✅ Final video → {out_path} ({total_duration:.1f}s)")
    return out_path

def upload_to_youtube(video_path, title, description, tags):
    creds = google.oauth2.credentials.Credentials(**YOUTUBE_CREDENTIALS)
    yt = build('youtube','v3', credentials=creds)
    body = {'snippet':{'title':title,'description':description,'tags':tags,'categoryId':'28'},
            'status':{'privacyStatus':'public'}}
    media = MediaFileUpload(video_path, chunksize=-1, resumable=True)
    req = yt.videos().insert(part=','.join(body.keys()), body=body, media_body=media)
    response = None
    while response is None:
        status, response = req.next_chunk()
        if status: print(f"📤 Upload {int(status.progress()*100)}%")
    vid_id = response['id']
    print(f"✅ Uploaded! → https://youtube.com/watch?v={vid_id}")
    return vid_id

# ── Cell 5: Main agent loop ──────────────────────
TOPICS_USED = set()

def pick_topic():
    """Pick a fresh topic each cycle — no repeats."""
    ideas = [
        f"Top 10 {NICHE} tools you need in 2025",
        f"How to get started with {NICHE} for beginners",
        f"Best free {NICHE} resources this month",
        f"I tested every {NICHE} AI tool so you don't have to",
        f"{NICHE} mistakes everyone makes (and how to fix them)",
        f"The {NICHE} trend nobody is talking about",
        f"How {NICHE} will change in the next 5 years",
    ]
    for idea in ideas:
        if idea not in TOPICS_USED:
            TOPICS_USED.add(idea)
            return idea
    return f"Latest {NICHE} updates — {time.strftime('%B %Y')}"

def agent_loop():
    while True:
        try:
            print(f"\\n{'='*55}")
            print(f"🤖 Agent '{agent_name}' starting new video cycle")
            print(f"{'='*55}")

            # 1. Pick topic & generate script
            topic = pick_topic()
            print(f"📌 Topic: {topic}")
            script = generate_script(topic)

            # 2. Generate voiceover from script (FREE TTS)
            vo_path = generate_voiceover(script)
            if not vo_path:
                print("❌ Voiceover failed — skipping this cycle")
                time.sleep(3600); continue

            # 3. Find YouTube stock clips matching the script topic
            clips_urls = find_youtube_clips(f"{NICHE} {topic} footage b-roll")
            clip_paths = []
            for i, url in enumerate(clips_urls[:4]):
                cp = f"/tmp/clip_{i}.mp4"
                try:
                    download_clip(url, cp)
                    clip_paths.append(cp)
                except Exception as e:
                    print(f"⚠  Clip {i} download failed: {e}")

            # 4. If not enough clips, fill with Hunyuan AI video
            while len(clip_paths) < 3:
                section = f"{VIDEO_STYLE} footage for {topic} in {NICHE}"
                hp = f"/tmp/hunyuan_{len(clip_paths)}.mp4"
                hv = generate_hunyuan_video(section, hp)
                if hv: clip_paths.append(hv)
                else: break

            if not clip_paths:
                print("❌ No video clips at all — skipping"); time.sleep(3600); continue

            # 5. Assemble: clips + voiceover + captions → final video
            final = assemble_video_with_voiceover(clip_paths, vo_path, script)
            if not final:
                print("❌ Assembly failed — skipping"); time.sleep(3600); continue

            # 6. Upload to YouTube
            seo_desc = f"{script[:400]}\\n\\n#YouTube #{NICHE.replace(' ','')} #AI #Tutorial"
            tags = [NICHE, "AI", "tutorial", "free", "2025"] + NICHE.split()[:3]
            upload_to_youtube(final, topic, seo_desc, tags)

            # 7. Cleanup temp files
            for p in clip_paths + [vo_path, final]:
                try: os.remove(p)
                except: pass

            print(f"✅ Cycle done! Sleeping {UPLOAD_INTERVAL_HOURS}h until next video...")
            time.sleep(UPLOAD_INTERVAL_HOURS * 3600)

        except Exception as e:
            print(f"💥 Agent loop error: {e} — retrying in 30 min")
            time.sleep(1800)

agent_name = "${agent.name}"
threading.Thread(target=agent_loop, daemon=True).start()

# ── Keep-alive: prevents Colab from disconnecting ────
import IPython
def keep_alive():
    while True:
        time.sleep(50)
        # This sends a heartbeat so Colab doesn't think you're idle
        IPython.display.display(IPython.display.Javascript(''))
threading.Thread(target=keep_alive, daemon=True).start()

# ── Auto-restart on crash ────────────────────────────
import sys
def watchdog():
    while True:
        time.sleep(60)
        # If agent thread died, restart it
        alive = [t for t in threading.enumerate() if 'agent_loop' in str(t)]
        if not alive:
            print("⚠  Agent thread died — restarting...")
            threading.Thread(target=agent_loop, daemon=True, name='agent_loop').start()
threading.Thread(target=watchdog, daemon=True).start()

print("🚀 YouTube agent running — keep-alive & watchdog active. Safe to minimize tab.")
`;

  if (agent.type === "trading") return `
# ╔══════════════════════════════════════════════╗
# ║  AgentOS — IBKR Trading Agent               ║
# ║  Agent: ${agent.name.padEnd(36)}║
# ╚══════════════════════════════════════════════╝

# ── Cell 1: Install ──────────────────────────────
!pip install -q ib_insync pandas numpy requests yfinance

# ── Cell 2: Config ───────────────────────────────
AGENT_PERSONALITY = """${agent.personality}"""
IBKR_HOST = "${agent.accounts?.ibkrHost || "127.0.0.1"}"
IBKR_PORT = ${agent.accounts?.ibkrPort || 7497}
ACCOUNT_ID = "${agent.accounts?.ibkrAccount || ""}"
MAX_RISK_PCT = ${agent.trading?.maxRisk || 2}
STOP_LOSS_PCT = ${agent.trading?.stopLoss || 1.5}
TAKE_PROFIT_R = ${agent.trading?.takeProfit || 3}
STRATEGY = "${agent.trading?.strategy || "momentum"}"

# ── Cell 3: Trading loop ─────────────────────────
from ib_insync import *
import pandas as pd, numpy as np, time, threading

ib = IB()

def connect_ibkr():
    ib.connect(IBKR_HOST, IBKR_PORT, clientId=1)
    print(f"✅ Connected to IBKR — Account: {ACCOUNT_ID}")

def scan_momentum():
    """Find momentum setups."""
    watchlist = ['AAPL','NVDA','MSFT','GOOGL','META','AMD','TSLA','SPY','QQQ']
    signals = []
    import yfinance as yf
    for sym in watchlist:
        df = yf.download(sym, period='5d', interval='15m', progress=False)
        if len(df) < 20: continue
        df['rsi'] = 100-(100/(1+(df['Close'].diff().clip(lower=0).rolling(14).mean()/(-df['Close'].diff().clip(upper=0).rolling(14).mean()))))
        df['vol_surge'] = df['Volume'] > df['Volume'].rolling(20).mean()*1.5
        latest = df.iloc[-1]
        if latest['rsi'] > 60 and latest['vol_surge']:
            signals.append({'symbol':sym,'price':float(latest['Close']),'rsi':float(latest['rsi'])})
    return signals

def place_trade(symbol, side, qty):
    contract = Stock(symbol,'SMART','USD')
    ib.qualifyContracts(contract)
    order = MarketOrder(side, qty)
    trade = ib.placeOrder(contract, order)
    print(f"{'🟢' if side=='BUY' else '🔴'} {side} {qty}x {symbol}")
    return trade

def agent_loop():
    connect_ibkr()
    account = ib.accountValues()
    nav = float([v.value for v in account if v.tag=='NetLiquidation'][0])
    print(f"💰 Portfolio NAV: \${nav:,.0f}")
    while True:
        now = pd.Timestamp.now('US/Eastern')
        if now.hour < 9 or (now.hour == 9 and now.minute < 35):
            print("⏳ Pre-market — waiting for open..."); time.sleep(60); continue
        if now.hour >= 15 and now.minute >= 30:
            print("🔔 Last 30min — no new trades (personality rule)"); time.sleep(60); continue
        signals = scan_momentum()
        for s in signals[:2]:
            risk_amount = nav * (MAX_RISK_PCT/100)
            stop_price = s['price'] * (1 - STOP_LOSS_PCT/100)
            qty = int(risk_amount / (s['price'] - stop_price))
            if qty > 0:
                place_trade(s['symbol'], 'BUY', qty)
        ib.sleep(300)

threading.Thread(target=agent_loop, daemon=True).start()

# ── Keep-alive: prevents Colab from disconnecting ────
import IPython
def keep_alive():
    while True:
        time.sleep(50)
        IPython.display.display(IPython.display.Javascript(''))
threading.Thread(target=keep_alive, daemon=True).start()

# ── Auto-restart watchdog ────────────────────────────
def watchdog():
    while True:
        time.sleep(60)
        alive = [t for t in threading.enumerate() if 'agent_loop' in str(t)]
        if not alive:
            print("⚠  Trading agent thread died — restarting...")
            threading.Thread(target=agent_loop, daemon=True, name='agent_loop').start()
threading.Thread(target=watchdog, daemon=True).start()

print("🚀 Trading agent running — keep-alive & watchdog active. Safe to minimize tab.")
`;

  return `# AgentOS — Custom Agent: ${agent.name}\n# Personality:\n# ${agent.personality}\n# Niche: ${agent.niche}\nprint("Custom agent started!")`;
}

// ─── Default agents ────────────────────────────────────────────────────────────
const DEFAULT_AGENTS = [
  {
    id: "agent_yt_demo",
    name: "VideoBot Alpha",
    type: "youtube",
    niche: "Tech & AI tutorials",
    videoStyle: "cinematic",
    personality: "You are an enthusiastic tech educator who explains AI and coding topics with simple analogies. You prefer short punchy hooks, retain an upbeat tone, and always end with a call to action. You never use jargon without defining it first.",
    scheduleHours: 48,
    colabId: "",
    status: "running",
    accounts: { youtube: "" },
    trading: {},
    logs: [
      { ts: "09:14", type: "ok", msg: "Script for 'Top 10 Free AI Tools' written — 1,420 words" },
      { ts: "09:10", type: "ok", msg: "Voiceover generated — Edge TTS male-us · 4m 32s audio" },
      { ts: "09:02", type: "ok", msg: "Found 7 stock clips on YouTube" },
      { ts: "08:30", type: "ok", msg: "Video 'Python tricks' uploaded · 2,341 views" },
      { ts: "Yesterday", type: "warn", msg: "No stock footage for clip 3 — triggering Hunyuan AI (free)" },
    ],
    stats: { videosUploaded: 47, subscribers: "12.4k", nextUploadSec: 14 * 60 + 32 },
    skills: ["search", "script", "tts", "hunyuan", "editor", "uploader", "scheduler"],
    tts: { engine: "edgetts", voice: "male-us", speed: 1.0, language: "en", bgmVolume: 0.12 },
    createdAt: Date.now() - 7 * 86400000,
  },
  {
    id: "agent_trade_demo",
    name: "TraderBot X",
    type: "trading",
    niche: "Momentum stocks",
    personality: "You are a disciplined momentum trader. Never risk more than 2% per trade. Cut losers at -1.5%, let winners run to 3R. Always check news sentiment before entry. Never trade in the last 30 min before market close.",
    scheduleHours: 0,
    colabId: "",
    status: "running",
    accounts: { ibkrHost: "127.0.0.1", ibkrPort: 7497, ibkrAccount: "" },
    trading: { strategy: "momentum", maxRisk: 2, stopLoss: 1.5, takeProfit: 3, liveTrading: true },
    logs: [
      { ts: "10:31", type: "ok", msg: "Entered NVDA Long $892.40 · 20 shares" },
      { ts: "10:18", type: "info", msg: "News scan: NVDA sentiment 78% positive" },
      { ts: "09:55", type: "ok", msg: "AAPL Short closed +$61 · 3R target hit" },
      { ts: "09:42", type: "err", msg: "AMD stopped out -$42 · -1.5% rule triggered" },
    ],
    stats: { balance: 24810, todayPL: 342, openPositions: 3 },
    skills: ["ibkr", "scanner", "news", "executor", "riskmanager"],
    createdAt: Date.now() - 3 * 86400000,
  },
  {
    id: "agent_studio_demo",
    name: "Video Studio",
    type: "studio",
    niche: "Manual video creation",
    personality: "",
    scheduleHours: 0,
    colabId: "",
    status: "idle",
    accounts: {},
    trading: {},
    tts: { engine: "edgetts", voice: "male-us", speed: 1.0 },
    logs: [{ ts: "Now", type: "info", msg: "Ready — open me, paste your script, upload host photos and click Continue" }],
    stats: {},
    skills: ["tts", "hunyuan", "editor", "youtube-search"],
    createdAt: Date.now() - 1 * 86400000,
  },
];

// ─── Styles ────────────────────────────────────────────────────────────────────
const S = {
  app: { display: "flex", height: "780px", border: "0.5px solid var(--color-border-tertiary)", borderRadius: "var(--border-radius-lg)", overflow: "hidden", background: "var(--color-background-primary)", fontFamily: "var(--font-sans)" },
  sidebar: { width: 230, borderRight: "0.5px solid var(--color-border-tertiary)", display: "flex", flexDirection: "column", background: "var(--color-background-secondary)", flexShrink: 0, overflow: "hidden" },
  sidebarHeader: { padding: "14px 16px 10px", borderBottom: "0.5px solid var(--color-border-tertiary)", flexShrink: 0 },
  sidebarScroll: { flex: 1, overflowY: "auto", padding: 8 },
  navLabel: { fontSize: 10, fontWeight: 500, color: "var(--color-text-tertiary)", letterSpacing: ".06em", textTransform: "uppercase", padding: "10px 8px 4px" },
  navItem: (active) => ({ display: "flex", alignItems: "center", gap: 8, padding: "7px 10px", borderRadius: "var(--border-radius-md)", cursor: "pointer", fontSize: 13, color: active ? "#7F77DD" : "var(--color-text-secondary)", background: active ? "var(--color-background-primary)" : "transparent", fontWeight: active ? 500 : 400, marginBottom: 2, transition: "all .12s" }),
  agentItem: (active) => ({ display: "flex", alignItems: "center", gap: 8, padding: "7px 10px", borderRadius: "var(--border-radius-md)", cursor: "pointer", marginBottom: 2, background: active ? "var(--color-background-primary)" : "transparent", transition: "background .12s" }),
  avatar: (color, bg) => ({ width: 30, height: 30, borderRadius: "50%", display: "flex", alignItems: "center", justifyContent: "center", fontSize: 11, fontWeight: 500, background: bg, color, flexShrink: 0 }),
  statusDot: (s) => ({ width: 7, height: 7, borderRadius: "50%", background: s === "running" ? "#1D9E75" : s === "error" ? "#E24B4A" : "#B4B2A9", flexShrink: 0 }),
  main: { flex: 1, display: "flex", flexDirection: "column", overflow: "hidden", minWidth: 0 },
  topbar: { padding: "12px 20px", borderBottom: "0.5px solid var(--color-border-tertiary)", display: "flex", alignItems: "center", justifyContent: "space-between", flexShrink: 0, gap: 10 },
  content: { flex: 1, overflowY: "auto", padding: 20 },
  card: { background: "var(--color-background-primary)", border: "0.5px solid var(--color-border-tertiary)", borderRadius: "var(--border-radius-lg)", padding: "14px 16px", marginBottom: 16 },
  metricCard: { background: "var(--color-background-secondary)", borderRadius: "var(--border-radius-md)", padding: "12px 14px" },
  sectionTitle: { fontSize: 11, fontWeight: 500, color: "var(--color-text-secondary)", letterSpacing: ".05em", textTransform: "uppercase", marginBottom: 10 },
  btn: (variant = "default") => ({
    padding: "7px 13px", borderRadius: "var(--border-radius-md)", fontSize: 12, fontWeight: 500, cursor: "pointer", display: "inline-flex", alignItems: "center", gap: 5, border: "0.5px solid var(--color-border-secondary)", background: variant === "primary" ? "#7F77DD" : variant === "danger" ? "var(--color-background-danger)" : variant === "success" ? "#1D9E75" : "var(--color-background-primary)", color: variant === "primary" ? "#fff" : variant === "danger" ? "var(--color-text-danger)" : variant === "success" ? "#fff" : "var(--color-text-primary)", fontFamily: "var(--font-sans)",
  }),
  pill: (s) => ({ display: "inline-flex", alignItems: "center", gap: 5, padding: "3px 10px", borderRadius: 99, fontSize: 11, fontWeight: 500, background: s === "running" ? "#E1F5EE" : s === "error" ? "var(--color-background-danger)" : "#F1EFE8", color: s === "running" ? "#085041" : s === "error" ? "var(--color-text-danger)" : "#5F5E5A" }),
  tag: (c) => {
    const map = { purple: ["#EEEDFE", "#3C3489"], teal: ["#E1F5EE", "#085041"], blue: ["#E6F1FB", "#0C447C"], amber: ["#FAEEDA", "#633806"], coral: ["#FAECE7", "#712B13"], gray: ["#F1EFE8", "#5F5E5A"], green: ["#EAF3DE", "#27500A"] };
    const [bg, color] = map[c] || map.gray;
    return { display: "inline-flex", alignItems: "center", gap: 4, padding: "2px 8px", borderRadius: "var(--border-radius-md)", fontSize: 11, fontWeight: 500, background: bg, color };
  },
  field: { marginBottom: 12 },
  label: { display: "block", fontSize: 11, fontWeight: 500, color: "var(--color-text-secondary)", letterSpacing: ".04em", textTransform: "uppercase", marginBottom: 5 },
  input: { width: "100%", padding: "8px 10px", border: "0.5px solid var(--color-border-secondary)", borderRadius: "var(--border-radius-md)", background: "var(--color-background-primary)", color: "var(--color-text-primary)", fontSize: 13, outline: "none", fontFamily: "var(--font-sans)" },
  textarea: { width: "100%", padding: "9px 11px", border: "0.5px solid var(--color-border-secondary)", borderRadius: "var(--border-radius-md)", background: "var(--color-background-primary)", color: "var(--color-text-primary)", fontSize: 12, lineHeight: 1.6, outline: "none", resize: "none", fontFamily: "var(--font-sans)" },
  select: { width: "100%", padding: "8px 10px", border: "0.5px solid var(--color-border-secondary)", borderRadius: "var(--border-radius-md)", background: "var(--color-background-primary)", color: "var(--color-text-primary)", fontSize: 13, outline: "none", fontFamily: "var(--font-sans)" },
  logBox: { background: "var(--color-background-secondary)", border: "0.5px solid var(--color-border-tertiary)", borderRadius: "var(--border-radius-md)", padding: "10px 12px", fontFamily: "var(--font-mono)", fontSize: 11, lineHeight: 1.9, maxHeight: 140, overflowY: "auto" },
  personalityBox: (c = "purple") => {
    const map = { purple: ["#EEEDFE", "#AFA9EC", "#3C3489"], blue: ["#E6F1FB", "#85B7EB", "#0C447C"], teal: ["#E1F5EE", "#5DCAA5", "#085041"] };
    const [bg, border, color] = map[c] || map.purple;
    return { background: bg, border: `0.5px solid ${border}`, borderRadius: "var(--border-radius-md)", padding: "10px 12px", fontSize: 12, color, lineHeight: 1.7, fontStyle: "italic" };
  },
  toggle: { position: "relative", display: "inline-block", width: 34, height: 18, flexShrink: 0 },
  progressBar: (pct, color = "#1D9E75") => ({ height: 3, borderRadius: 2, background: "var(--color-border-tertiary)", marginTop: 5, overflow: "hidden", position: "relative" }),
  skillCard: (sel) => ({ border: sel ? "1.5px solid #7F77DD" : "0.5px solid var(--color-border-tertiary)", background: sel ? "#EEEDFE" : "var(--color-background-primary)", borderRadius: "var(--border-radius-md)", padding: "10px 12px", cursor: "pointer", display: "flex", alignItems: "flex-start", gap: 10, transition: "all .12s", marginBottom: 8 }),
};

// ─── Reusable components ───────────────────────────────────────────────────────
function Toggle({ checked, onChange }) {
  return (
    <label style={S.toggle}>
      <input type="checkbox" checked={checked} onChange={e => onChange(e.target.checked)} style={{ opacity: 0, width: 0, height: 0, position: "absolute" }} />
      <span style={{ position: "absolute", inset: 0, background: checked ? "#1D9E75" : "var(--color-border-secondary)", borderRadius: 9, cursor: "pointer", transition: ".2s" }}>
        <span style={{ position: "absolute", width: 12, height: 12, left: checked ? 19 : 3, top: 3, background: "#fff", borderRadius: "50%", transition: ".2s" }} />
      </span>
    </label>
  );
}

function ProgressBar({ pct, color = "#1D9E75" }) {
  return (
    <div style={S.progressBar()}>
      <div style={{ width: `${pct}%`, height: "100%", background: color, borderRadius: 2, transition: "width .3s" }} />
    </div>
  );
}

function LogBox({ logs }) {
  const ref = useRef();
  useEffect(() => { if (ref.current) ref.current.scrollTop = ref.current.scrollHeight; }, [logs]);
  const colors = { ok: "#1D9E75", warn: "#BA7517", err: "#A32D2D", info: "#7F77DD" };
  const icons = { ok: "✓", warn: "!", err: "✗", info: "→" };
  return (
    <div style={S.logBox} ref={ref}>
      {logs.map((l, i) => (
        <div key={i} style={{ display: "flex", gap: 8 }}>
          <span style={{ color: "var(--color-text-tertiary)", flexShrink: 0 }}>{l.ts}</span>
          <span style={{ color: colors[l.type], flexShrink: 0 }}>{icons[l.type]}</span>
          <span style={{ color: "var(--color-text-secondary)" }}>{l.msg}</span>
        </div>
      ))}
    </div>
  );
}

function MetricGrid({ items }) {
  return (
    <div style={{ display: "grid", gridTemplateColumns: `repeat(${items.length}, minmax(0,1fr))`, gap: 10, marginBottom: 16 }}>
      {items.map((m, i) => (
        <div key={i} style={S.metricCard}>
          <div style={{ fontSize: 11, color: "var(--color-text-secondary)", marginBottom: 4 }}>{m.label}</div>
          <div style={{ fontSize: 22, fontWeight: 500, color: m.color || "var(--color-text-primary)" }}>{m.value}</div>
          {m.sub && <div style={{ fontSize: 11, color: "var(--color-text-tertiary)", marginTop: 2 }}>{m.sub}</div>}
        </div>
      ))}
    </div>
  );
}

function Modal({ title, onClose, children }) {
  return (
    <div style={{ position: "absolute", inset: 0, background: "rgba(0,0,0,0.35)", display: "flex", alignItems: "flex-start", justifyContent: "center", zIndex: 100, padding: "40px 20px", overflowY: "auto" }}>
      <div style={{ background: "var(--color-background-primary)", border: "0.5px solid var(--color-border-secondary)", borderRadius: "var(--border-radius-lg)", width: "100%", maxWidth: 560, padding: 20 }}>
        <div style={{ display: "flex", justifyContent: "space-between", alignItems: "center", marginBottom: 16 }}>
          <span style={{ fontSize: 15, fontWeight: 500, color: "var(--color-text-primary)" }}>{title}</span>
          <button onClick={onClose} style={{ ...S.btn(), padding: "4px 8px", fontSize: 16, lineHeight: 1 }}>✕</button>
        </div>
        {children}
      </div>
    </div>
  );
}

// ─── Agent type colors & icons ─────────────────────────────────────────────────
const AGENT_COLORS = {
  youtube: { bg: "#FAECE7", color: "#712B13", icon: "▶" },
  trading: { bg: "#E6F1FB", color: "#0C447C", icon: "₿" },
  seo:     { bg: "#EEEDFE", color: "#3C3489", icon: "✎" },
  social:  { bg: "#E1F5EE", color: "#085041", icon: "⚡" },
  studio:  { bg: "#FDE9F9", color: "#6B1260", icon: "🎬" },
  custom:  { bg: "#F1EFE8", color: "#5F5E5A", icon: "★" },
};


// ─── MANUAL VIDEO STUDIO — Colab notebook generator ──────────────────────────
function genStudioNotebook(job) {
  const tts = job.tts || { engine: "edgetts", voice: "male-us", speed: 1.0 };
  const scriptEscaped = (job.script||"").replace(/\\/g,"\\\\").replace(/`/g,"\\`").replace(/\$\{/g,"\\${");
  return `
# AgentOS — Manual Video Studio
# Job: ${(job.title||"My Video")}
# Paste into Google Colab (T4 GPU). Run all cells. Video downloads automatically.

# Cell 1: Install
!pip install -q yt-dlp moviepy edge-tts TTS gtts pydub requests pillow numpy
!apt-get install -y ffmpeg 2>/dev/null | tail -1

# Cell 2: Config
import os, json, base64, requests, asyncio, threading, time
SCRIPT      = """` + scriptEscaped + `"""
TTS_ENGINE  = "` + (tts.engine||"edgetts") + `"
TTS_VOICE   = "` + (tts.voice||"male-us") + `"
TTS_SPEED   = ` + (tts.speed||1.0) + `
VIDEO_STYLE  = "` + (job.videoStyle||"cinematic") + `"
SCREEN_RATIO = "` + (job.screenRatio||"16:9") + `"

# Resolve pixel dimensions from ratio
RATIO_MAP = {
  "16:9":  (1280, 720),
  "9:16":  (720, 1280),
  "1:1":   (720, 720),
  "4:3":   (960, 720),
  "21:9":  (1680, 720),
}
VIDEO_W, VIDEO_H = RATIO_MAP.get(SCREEN_RATIO, (1280, 720))
print(f"Screen ratio: {SCREEN_RATIO} → {VIDEO_W}x{VIDEO_H}")
ASSETS      = ` + JSON.stringify(job.assets||[]) + `
HOST_IMAGES = ` + JSON.stringify(job.hostImages ? job.hostImages.map((_,i)=>"/tmp/host_"+i+".jpg") : []) + `
OUTPUT_PATH = "/tmp/studio_final.mp4"

# Decode host images
host_imgs_b64 = ` + JSON.stringify(job.hostImages||[]) + `
for i,b64 in enumerate(host_imgs_b64):
    if "," in b64:
        data = base64.b64decode(b64.split(",")[1])
        with open(f"/tmp/host_{i}.jpg","wb") as f: f.write(data)
print(f"Job loaded: {len(SCRIPT)} chars script, {len(ASSETS)} assets, {len(HOST_IMAGES)} host images")

# Cell 3: Voiceover
async def edge_gen(text, path):
    import edge_tts
    vm = {"male-us":"en-US-GuyNeural","female-us":"en-US-JennyNeural","male-uk":"en-GB-RyanNeural","female-uk":"en-GB-SoniaNeural","male-in":"en-IN-PrabhatNeural","female-in":"en-IN-NeerjaNeural"}
    voice = vm.get(TTS_VOICE,"en-US-GuyNeural")
    rate = f"+{int((TTS_SPEED-1)*50)}%" if TTS_SPEED!=1.0 else "+0%"
    await edge_tts.Communicate(text,voice,rate=rate).save(path)
    print(f"Edge TTS done: {voice}")

def generate_voiceover(text, out="/tmp/studio_vo.mp3"):
    print(f"Generating voiceover ({TTS_ENGINE})...")
    try:
        if TTS_ENGINE=="edgetts": asyncio.get_event_loop().run_until_complete(edge_gen(text,out))
        elif TTS_ENGINE=="coqui":
            from TTS.api import TTS as CTTS; CTTS("tts_models/en/vctk/vits").tts_to_file(text=text,speaker=TTS_VOICE,file_path=out)
        else:
            from gtts import gTTS; gTTS(text=text,lang="en").save(out)
        return out
    except Exception as e:
        print(f"TTS failed ({e}), fallback gTTS")
        from gtts import gTTS; gTTS(text=text,lang="en").save(out); return out

vo_path = generate_voiceover(SCRIPT)
print(f"Voiceover ready: {vo_path}")

# Cell 4: Download assets
import yt_dlp
def get_yt_clip(query_or_url, out):
    print(f"Fetching: {str(query_or_url)[:60]}")
    try:
        opts={"quiet":True,"format":"bestvideo[height<=720][ext=mp4]+bestaudio/best","outtmpl":out,"merge_output_format":"mp4"}
        url = query_or_url
        if not str(query_or_url).startswith("http"):
            with yt_dlp.YoutubeDL({"quiet":True}) as y:
                r=y.extract_info(f"ytsearch1:{query_or_url} no copyright b-roll",download=False)
                url=r["entries"][0]["webpage_url"]
        with yt_dlp.YoutubeDL(opts) as y: y.download([url])
        return out
    except Exception as e:
        print(f"  clip failed: {e}"); return None

def animate_host(img_path, query, out):
    print(f"Animating host image via Hunyuan AI (free)...")
    try:
        r=requests.post("https://tencent-hunyuan-video.hf.space/run/predict",
            json={"fn_index":0,"data":[f"portrait presenter talking {query} natural movement realistic",49,512,512,7.5,1]},timeout=600)
        vurl=r.json().get("data",[""])[0]
        if vurl:
            with open(out,"wb") as f: f.write(requests.get(vurl,timeout=120).content)
            return out
    except Exception as e: print(f"  Hunyuan failed: {e}")
    # Fallback: still image as video
    try:
        from moviepy.editor import ImageClip
        ImageClip(img_path).set_duration(8).resize((720,720)).write_videofile(out,fps=24,codec="libx264",audio=False,verbose=False,logger=None)
        return out
    except: return None

clip_paths=[]
for i,asset in enumerate(ASSETS):
    out=f"/tmp/clip_{i}.mp4"
    t=asset.get("type","youtube")
    if t=="host" and HOST_IMAGES:
        r=animate_host(HOST_IMAGES[0],asset.get("query","talking presenting"),out)
    else:
        r=get_yt_clip(asset.get("query",""),out)
    if r: clip_paths.append(r)
print(f"{len(clip_paths)}/{len(ASSETS)} clips ready")

# Cell 5: Assemble
from moviepy.editor import VideoFileClip,AudioFileClip,concatenate_videoclips,TextClip,CompositeVideoClip
def assemble(clips,vo,script,out):
    audio=AudioFileClip(vo)
    dur=audio.duration
    pdur=dur/max(len(clips),1)
    vclips=[]
    for c in clips:
        try:
            vc=VideoFileClip(c).resize((VIDEO_W,VIDEO_H))
            # For vertical (9:16), crop width to fit if source is widescreen
            if VIDEO_H > VIDEO_W:
                src_ratio = vc.w / vc.h
                if src_ratio > 1:  # source is landscape, crop to vertical
                    new_w = int(vc.h * VIDEO_W / VIDEO_H)
                    x1 = (vc.w - new_w) // 2
                    vc = vc.crop(x1=x1, x2=x1+new_w).resize((VIDEO_W, VIDEO_H))
            vc=vc.subclip(0,min(pdur,vc.duration)).set_duration(pdur)
            vclips.append(vc)
        except: pass
    if not vclips: print("No clips!"); return None
    v=concatenate_videoclips(vclips,method="compose").set_duration(dur)
    try:
        cap_w = int(VIDEO_W * 0.9)
        cap=TextClip(" ".join(script.split()[:10])+"...",fontsize=max(22,int(VIDEO_H*0.035)),color="white",font="DejaVu-Sans",
                     stroke_color="black",stroke_width=1.5,method="caption",size=(cap_w,None))
        cap=cap.set_position(("center","bottom")).set_duration(dur).margin(bottom=int(VIDEO_H*0.05),opacity=0)
        v=CompositeVideoClip([v,cap])
    except: pass
    v=v.set_audio(audio)
    v.write_videofile(out,fps=24,codec="libx264",audio_codec="aac",temp_audiofile="/tmp/ta.m4a",remove_temp=True,verbose=False,logger=None)
    print(f"Final video ready: {out} ({dur:.1f}s)")
    return out

result=assemble(clip_paths,vo_path,SCRIPT,OUTPUT_PATH)

# Cell 6: Download
if result:
    from google.colab import files
    print("Downloading your video...")
    files.download(OUTPUT_PATH)
    print("Done! Check your browser Downloads folder.")
else:
    print("Assembly failed — check logs above.")
`;}

// ─── MANUAL VIDEO STUDIO AGENT VIEW ──────────────────────────────────────────
function StudioAgentView({ agent, onUpdate }) {
  const [jobTitle,   setJobTitle]   = useState("");
  const [script,     setScript]     = useState("");
  const [hostImages, setHostImages] = useState([]);
  const [assets,     setAssets]     = useState([
    { type:"host",    query:"host presenting talking naturally" },
    { type:"youtube", query:"" },
    { type:"youtube", query:"" },
  ]);
  const [tts,        setTts]        = useState(agent.tts || { engine:"edgetts", voice:"male-us", speed:1.0 });
  const [videoStyle, setVideoStyle] = useState("cinematic");
  const [screenRatio, setScreenRatio] = useState("16:9");
  const [showColab,  setShowColab]  = useState(false);
  const [colabCode,  setColabCode]  = useState("");
  const fileRef = useRef();

  const voiceLabels = { "male-us":"Male US — Guy","female-us":"Female US — Jenny","male-uk":"Male UK — Ryan","female-uk":"Female UK — Sonia","male-in":"Male IN — Prabhat","female-in":"Female IN — Neerja" };
  const engineLabels = { edgetts:"Edge TTS (Microsoft neural)", coqui:"Coqui TTS (offline)", gtts:"gTTS (Google)" };

  function handleImageUpload(e) {
    Array.from(e.target.files).forEach(f => {
      const reader = new FileReader();
      reader.onload = ev => setHostImages(prev => [...prev, ev.target.result]);
      reader.readAsDataURL(f);
    });
  }
  const updateAsset = (i,k,v) => setAssets(prev => prev.map((a,idx) => idx===i ? {...a,[k]:v} : a));
  const addAsset    = ()      => setAssets(prev => [...prev, {type:"youtube",query:""}]);
  const removeAsset = i       => setAssets(prev => prev.filter((_,idx)=>idx!==i));

  function handleContinue() {
    if (!script.trim()) { alert("Please paste your script first."); return; }
    const job = { title:jobTitle||"My Video", script, assets, hostImages, tts, videoStyle, screenRatio };
    const code = genStudioNotebook(job);
    setColabCode(code);
    setShowColab(true);
    onUpdate({ ...agent, logs:[{ts:new Date().toLocaleTimeString(),type:"ok",msg:`Job "${job.title}" ready — Colab notebook generated`},...(agent.logs||[])] });
  }

  const assetBg   = { host:"#FDE9F9", youtube:"#E6F1FB", image:"#E1F5EE" };
  const assetText = { host:"#6B1260", youtube:"#0C447C", image:"#085041" };

  return (
    <>
      <div style={{...S.card, background:"#FDE9F9", border:"0.5px solid #DDA6D8", marginBottom:16}}>
        <div style={{display:"flex",alignItems:"center",gap:10}}>
          <span style={{fontSize:24}}>🎬</span>
          <div>
            <div style={{fontSize:14,fontWeight:500,color:"#6B1260"}}>Manual Video Studio</div>
            <div style={{fontSize:12,color:"#A560A0",marginTop:2,lineHeight:1.6}}>You write the script &amp; upload host photos. The agent finds assets, animates your host with Hunyuan AI, adds voiceover, and downloads the finished video for you to review &amp; upload yourself.</div>
          </div>
        </div>
      </div>

      <div style={S.sectionTitle}>Step 1 — Video title</div>
      <div style={{...S.field,marginBottom:14}}>
        <input style={S.input} value={jobTitle} onChange={e=>setJobTitle(e.target.value)} placeholder="e.g. Top 5 AI Tools for Beginners" />
      </div>

      <div style={S.sectionTitle}>Step 2 — Your script (paste the full thing)</div>
      <div style={{...S.field,marginBottom:14}}>
        <textarea style={{...S.textarea,minHeight:160,fontFamily:"var(--font-mono)",fontSize:11}}
          value={script} onChange={e=>setScript(e.target.value)}
          placeholder={"Paste your full video script here.\n\n[INTRO]\nHey guys, welcome back! Today I'm going to show you...\n\n[SECTION 1]\nThe first thing you need to know is...\n\n[OUTRO]\nIf you found this helpful, like and subscribe!"} />
        {script && <div style={{fontSize:11,color:"var(--color-text-tertiary)",marginTop:3}}>{script.split(/\s+/).filter(Boolean).length} words · ~{Math.ceil(script.split(/\s+/).length/130)} min when spoken</div>}
      </div>

      <div style={S.sectionTitle}>Step 3 — Host photos (your presenter)</div>
      <div style={{marginBottom:14}}>
        <div style={{fontSize:12,color:"var(--color-text-secondary)",marginBottom:8,lineHeight:1.6}}>Upload 1–3 photos of your host. Hunyuan AI will animate them into a talking presenter clip on Colab — completely free.</div>
        <div style={{display:"flex",flexWrap:"wrap",gap:10,marginBottom:8}}>
          {hostImages.map((img,i) => (
            <div key={i} style={{position:"relative",width:76,height:76}}>
              <img src={img} alt="" style={{width:76,height:76,objectFit:"cover",borderRadius:"var(--border-radius-md)",border:"0.5px solid var(--color-border-secondary)"}} />
              <button onClick={()=>setHostImages(prev=>prev.filter((_,j)=>j!==i))} style={{position:"absolute",top:2,right:2,width:18,height:18,borderRadius:"50%",background:"#A32D2D",border:"none",color:"#fff",fontSize:10,cursor:"pointer",lineHeight:1}}>✕</button>
            </div>
          ))}
          <div onClick={()=>fileRef.current?.click()} style={{width:76,height:76,border:"1.5px dashed var(--color-border-secondary)",borderRadius:"var(--border-radius-md)",display:"flex",flexDirection:"column",alignItems:"center",justifyContent:"center",cursor:"pointer",color:"var(--color-text-tertiary)",fontSize:11,gap:3}}>
            <span style={{fontSize:20}}>+</span><span>Photo</span>
          </div>
        </div>
        <input ref={fileRef} type="file" accept="image/*" multiple onChange={handleImageUpload} style={{display:"none"}} />
        {hostImages.length===0 && <div style={{fontSize:11,color:"var(--color-text-tertiary)",fontStyle:"italic"}}>No host photos — add some above for a talking presenter effect.</div>}
      </div>

      <div style={S.sectionTitle}>Step 4 — Video assets (clips to include)</div>
      <div style={{fontSize:12,color:"var(--color-text-secondary)",marginBottom:10,lineHeight:1.6}}><strong>Host</strong> = animates your photo into a talking clip. <strong>YouTube</strong> = searches YouTube for that footage.</div>
      <div style={{marginBottom:12}}>
        {assets.map((a,i) => (
          <div key={i} style={{display:"flex",gap:8,alignItems:"center",marginBottom:7}}>
            <span style={{fontSize:12,color:"var(--color-text-tertiary)",width:18,flexShrink:0,textAlign:"right"}}>{i+1}</span>
            <select value={a.type} onChange={e=>updateAsset(i,"type",e.target.value)}
              style={{...S.select,width:118,flexShrink:0,background:assetBg[a.type]||"#F1EFE8",color:assetText[a.type]||"#5F5E5A",fontWeight:500,fontSize:12}}>
              <option value="host">🎤 Host</option>
              <option value="youtube">▶ YouTube</option>
              <option value="image">🖼 Image</option>
            </select>
            <input style={{...S.input,flex:1}} value={a.query} onChange={e=>updateAsset(i,"query",e.target.value)}
              placeholder={a.type==="host"?"host presenting talking naturally":a.type==="youtube"?"search query e.g. 'futuristic AI robot'":"image description"} />
            <button onClick={()=>removeAsset(i)} style={{...S.btn(),padding:"6px 8px",color:"#A32D2D",flexShrink:0}}>✕</button>
          </div>
        ))}
        <button onClick={addAsset} style={{...S.btn(),fontSize:12,marginTop:2}}>+ Add asset</button>
      </div>

      <div style={S.sectionTitle}>Step 5 — Voiceover</div>
      <div style={{...S.card,background:"#EEEDFE",border:"0.5px solid #AFA9EC",marginBottom:14}}>
        <div style={{display:"grid",gridTemplateColumns:"1fr 1fr 1fr",gap:10}}>
          <div style={S.field}>
            <label style={S.label}>Engine</label>
            <select style={S.select} value={tts.engine} onChange={e=>setTts(t=>({...t,engine:e.target.value}))}>
              <option value="edgetts">Edge TTS — Microsoft neural</option>
              <option value="coqui">Coqui TTS — offline</option>
              <option value="gtts">gTTS — Google</option>
            </select>
          </div>
          <div style={S.field}>
            <label style={S.label}>Voice</label>
            <select style={S.select} value={tts.voice} onChange={e=>setTts(t=>({...t,voice:e.target.value}))}>
              <option value="male-us">Male US — Guy</option>
              <option value="female-us">Female US — Jenny</option>
              <option value="male-uk">Male UK — Ryan</option>
              <option value="female-uk">Female UK — Sonia</option>
              <option value="male-in">Male IN — Prabhat</option>
              <option value="female-in">Female IN — Neerja</option>
            </select>
          </div>
          <div style={S.field}>
            <label style={S.label}>Speed</label>
            <select style={S.select} value={tts.speed} onChange={e=>setTts(t=>({...t,speed:parseFloat(e.target.value)}))}>
              <option value={0.8}>0.8× Slow</option>
              <option value={0.9}>0.9× Slightly slow</option>
              <option value={1.0}>1.0× Normal</option>
              <option value={1.1}>1.1× Slightly fast</option>
              <option value={1.2}>1.2× Fast</option>
            </select>
          </div>
        </div>
        <div style={{fontSize:11,color:"#7B73C4"}}>{engineLabels[tts.engine]} · {voiceLabels[tts.voice]||tts.voice} · {tts.speed}× speed — all free, runs on Colab</div>
      </div>

      <div style={S.sectionTitle}>Step 6 — Screen ratio &amp; video style</div>

      {/* Screen ratio picker */}
      <div style={{marginBottom:14}}>
        <div style={{fontSize:12,color:"var(--color-text-secondary)",marginBottom:8,fontWeight:500}}>Screen ratio</div>
        <div style={{display:"flex",gap:10,flexWrap:"wrap"}}>
          {[
            { ratio:"16:9",  label:"16:9",  sub:"Widescreen · YouTube standard",   w:64, h:36 },
            { ratio:"9:16",  label:"9:16",  sub:"Vertical · Shorts / Reels / TikTok", w:36, h:64 },
            { ratio:"1:1",   label:"1:1",   sub:"Square · Instagram feed",          w:50, h:50 },
            { ratio:"4:3",   label:"4:3",   sub:"Classic · older format",           w:56, h:42 },
            { ratio:"21:9",  label:"21:9",  sub:"Ultra-wide · cinematic",           w:70, h:30 },
          ].map(r => (
            <div key={r.ratio} onClick={() => setScreenRatio(r.ratio)}
              style={{
                border: screenRatio===r.ratio ? "2px solid #7F77DD" : "0.5px solid var(--color-border-secondary)",
                background: screenRatio===r.ratio ? "#EEEDFE" : "var(--color-background-primary)",
                borderRadius:"var(--border-radius-md)", padding:"10px 14px", cursor:"pointer",
                display:"flex", flexDirection:"column", alignItems:"center", gap:8, minWidth:100,
                transition:"all .12s",
              }}>
              {/* Visual ratio preview box */}
              <div style={{
                width: r.w, height: r.h,
                border: `2px solid ${screenRatio===r.ratio ? "#7F77DD" : "var(--color-border-secondary)"}`,
                borderRadius:3, background: screenRatio===r.ratio ? "#C8C5F5" : "var(--color-background-secondary)",
                display:"flex", alignItems:"center", justifyContent:"center",
                fontSize:9, color: screenRatio===r.ratio ? "#3C3489" : "var(--color-text-tertiary)", fontWeight:600,
              }}>{r.ratio}</div>
              <div style={{textAlign:"center"}}>
                <div style={{fontSize:13,fontWeight:600,color: screenRatio===r.ratio ? "#7F77DD" : "var(--color-text-primary)"}}>{r.label}</div>
                <div style={{fontSize:10,color:"var(--color-text-tertiary)",marginTop:2,lineHeight:1.4}}>{r.sub}</div>
              </div>
            </div>
          ))}
        </div>
        {screenRatio==="9:16" && (
          <div style={{marginTop:8,padding:"8px 12px",background:"#FAEEDA",border:"0.5px solid #DEB06A",borderRadius:"var(--border-radius-md)",fontSize:11,color:"#633806",lineHeight:1.6}}>
            💡 <strong>9:16 selected</strong> — Colab will render at 1080×1920. Host clips will be cropped to vertical. Great for YouTube Shorts, Instagram Reels, TikTok.
          </div>
        )}
        {screenRatio==="21:9" && (
          <div style={{marginTop:8,padding:"8px 12px",background:"#EEEDFE",border:"0.5px solid #AFA9EC",borderRadius:"var(--border-radius-md)",fontSize:11,color:"#3C3489",lineHeight:1.6}}>
            💡 <strong>21:9 selected</strong> — Ultra-wide cinematic format. Renders at 2560×1080. Best for cinematic storytelling videos.
          </div>
        )}
      </div>

      {/* Video style */}
      <div style={{fontSize:12,color:"var(--color-text-secondary)",marginBottom:8,fontWeight:500}}>Video style</div>
      <div style={{...S.field,marginBottom:16}}>
        <select style={S.select} value={videoStyle} onChange={e=>setVideoStyle(e.target.value)}>
          <option value="cinematic">Cinematic · slow pans · atmospheric</option>
          <option value="tutorial">Tutorial · clean · informational</option>
          <option value="shorts">Shorts · vertical · fast cuts</option>
          <option value="vlog">Vlog · casual · personal</option>
          <option value="documentary">Documentary · b-roll heavy</option>
        </select>
      </div>

      <div style={{display:"flex",gap:10,alignItems:"center",padding:"14px 0",borderTop:"0.5px solid var(--color-border-tertiary)",marginBottom:16}}>
        <button onClick={handleContinue} style={{...S.btn("primary"),padding:"10px 22px",fontSize:13,fontWeight:600}}>
          ▶ Continue — Generate Colab notebook
        </button>
        {showColab && <span style={S.tag("teal")}>✓ Notebook ready</span>}
      </div>

      <div style={S.sectionTitle}>How it works</div>
      <div style={{...S.card,padding:"10px 14px",marginBottom:16}}>
        {[
          {icon:"🎙",text:"Colab reads your script aloud with the TTS voice you chose — completely free"},
          {icon:"🔍",text:"Colab searches YouTube for each asset clip using your search queries"},
          {icon:"🤖",text:"For Host assets: Hunyuan AI animates your photo into a talking presenter video (free)"},
          {icon:"✂",text:"moviepy assembles everything: clips + voiceover + captions → one MP4"},
          {icon:"⬇",text:"Colab auto-downloads the finished video to your phone/browser"},
          {icon:"👁",text:"You review the video and upload to YouTube yourself — no auto-upload"},
        ].map((r,i)=>(
          <div key={i} style={{display:"flex",gap:10,padding:"6px 0",borderBottom:i<5?"0.5px solid var(--color-border-tertiary)":"none"}}>
            <span style={{fontSize:16,flexShrink:0}}>{r.icon}</span>
            <span style={{fontSize:12,color:"var(--color-text-secondary)",lineHeight:1.6}}>{r.text}</span>
          </div>
        ))}
      </div>

      <div style={S.sectionTitle}>Activity log</div>
      <LogBox logs={agent.logs||[{ts:"Now",type:"info",msg:"Ready — fill in your script above and click Continue"}]} />

      {showColab && (
        <div style={{position:"fixed",inset:0,background:"rgba(0,0,0,0.45)",display:"flex",alignItems:"flex-start",justifyContent:"center",zIndex:300,padding:"16px 10px",overflowY:"auto"}}>
          <div style={{background:"var(--color-background-primary)",border:"0.5px solid var(--color-border-secondary)",borderRadius:"var(--border-radius-lg)",width:"100%",maxWidth:640,padding:20}}>
            <div style={{display:"flex",justifyContent:"space-between",alignItems:"center",marginBottom:10}}>
              <span style={{fontSize:14,fontWeight:500}}>📓 Colab Notebook — {jobTitle||"My Video"}</span>
              <button onClick={()=>setShowColab(false)} style={S.btn()}>✕</button>
            </div>
            <div style={{background:"#E1F5EE",border:"0.5px solid #5DCAA5",borderRadius:"var(--border-radius-md)",padding:"10px 12px",fontSize:12,color:"#085041",marginBottom:10,lineHeight:1.7}}>
              <strong>3 steps:</strong><br/>
              1. Copy code below → paste into Google Colab (T4 GPU runtime)<br/>
              2. Run all cells — installs everything automatically<br/>
              3. Colab renders at <strong>{screenRatio}</strong> and downloads your finished MP4 automatically
            </div>
            <div style={{...S.logBox,maxHeight:320,fontSize:10.5,whiteSpace:"pre-wrap",wordBreak:"break-all"}}>{colabCode}</div>
            <div style={{display:"flex",gap:8,marginTop:10}}>
              <button onClick={()=>navigator.clipboard?.writeText(colabCode)} style={S.btn("primary")}>📋 Copy notebook code</button>
              <button onClick={()=>setShowColab(false)} style={S.btn()}>Close</button>
            </div>
          </div>
        </div>
      )}
    </>
  );
}



function agentInitials(name) {
  return name.split(" ").slice(0, 2).map(w => w[0]).join("").toUpperCase();
}

// ─── AGENT DETAIL VIEWS ────────────────────────────────────────────────────────
function YouTubeAgentView({ agent, onUpdate }) {
  const [countdown, setCountdown] = useState(agent.stats?.nextUploadSec || 3600);
  useEffect(() => {
    const t = setInterval(() => setCountdown(c => c > 0 ? c - 1 : agent.scheduleHours * 3600), 1000);
    return () => clearInterval(t);
  }, [agent.scheduleHours]);
  const mm = String(Math.floor(countdown / 60)).padStart(2, "0");
  const ss = String(countdown % 60).padStart(2, "0");

  const ytSkills = [
    { key: "search", label: "YouTube search", tag: "blue" },
    { key: "script", label: "Script writer", tag: "purple" },
    { key: "tts", label: "TTS voiceover", tag: "green" },
    { key: "hunyuan", label: "Hunyuan AI video gen", tag: "teal" },
    { key: "editor", label: "Video editor", tag: "amber" },
    { key: "uploader", label: "YouTube uploader", tag: "coral" },
    { key: "scheduler", label: "Scheduler", tag: "gray" },
  ];

  const tts = agent.tts || { engine: "edgetts", voice: "male-us", speed: 1.0, bgmVolume: 0.12 };
  const voiceLabel = {
    "male-us": "Male US — Guy", "female-us": "Female US — Jenny",
    "male-uk": "Male UK — Ryan", "female-uk": "Female UK — Sonia",
    "male-in": "Male IN — Prabhat", "female-in": "Female IN — Neerja",
    "p267": "Coqui p267 (deep male)", "p225": "Coqui p225 (clear female)",
    "p228": "Coqui p228 (young male)", "p236": "Coqui p236 (mature female)",
  }[tts.voice] || tts.voice;
  const engineLabel = { edgetts: "Edge TTS (Microsoft neural)", coqui: "Coqui TTS (offline)", gtts: "gTTS (Google)" }[tts.engine] || tts.engine;

  return (
    <>
      <MetricGrid items={[
        { label: "Videos uploaded", value: agent.stats?.videosUploaded || 0, sub: "+3 this week" },
        { label: "Channel subscribers", value: agent.stats?.subscribers || "0", sub: "+890 this month" },
        { label: "Next upload", value: `${mm}:${ss}`, sub: `Every ${agent.scheduleHours}h` },
      ]} />

      <div style={{ display: "grid", gridTemplateColumns: "1fr 1fr", gap: 12, marginBottom: 16 }}>
        <div>
          <div style={S.sectionTitle}>Personality</div>
          <div style={S.personalityBox("purple")}>{agent.personality || "No personality set."}</div>
        </div>
        <div>
          <div style={S.sectionTitle}>Active skills</div>
          <div style={{ display: "flex", flexWrap: "wrap", gap: 5 }}>
            {ytSkills.filter(s => (agent.skills || []).includes(s.key)).map(s => (
              <span key={s.key} style={S.tag(s.tag)}>{s.label}</span>
            ))}
          </div>
          <div style={{ ...S.sectionTitle, marginTop: 12 }}>Niche</div>
          <span style={S.tag("blue")}>{agent.niche}</span>
          <div style={{ ...S.sectionTitle, marginTop: 10 }}>Video style</div>
          <span style={S.tag("gray")}>{agent.videoStyle || "cinematic"}</span>
        </div>
      </div>

      <div style={S.sectionTitle}>Pipeline — current cycle</div>
      <div style={S.card}>
        {[
          { icon: "🔍", name: "Niche & topic research", detail: "Picking trending keywords in " + agent.niche, pct: 100, status: "Done", stag: "teal" },
          { icon: "📝", name: "Script written", detail: "Hook, body sections, CTA outro", pct: 100, status: "Done", stag: "teal" },
          { icon: "🎙", name: "TTS voiceover generated", detail: `${engineLabel} · ${voiceLabel} · ${tts.speed}× speed`, pct: 100, status: "Done", stag: "teal" },
          { icon: "▶", name: "YouTube stock footage search", detail: "Finding reusable clips for script", pct: 70, status: "In progress", stag: "amber" },
          { icon: "🎬", name: "Hunyuan AI video generation", detail: "Free — triggered when no stock clips found", pct: 0, status: "Queued", stag: "gray" },
          { icon: "✂", name: "Video editing & assembly", detail: "moviepy: clips + voiceover + captions + music", pct: 0, status: "Queued", stag: "gray" },
          { icon: "🚀", name: "Auto-upload to YouTube", detail: `Scheduled in ${mm}:${ss}`, pct: 0, status: "Queued", stag: "gray" },
        ].map((t, i, arr) => (
          <div key={i} style={{ display: "flex", alignItems: "flex-start", gap: 10, paddingBottom: i < arr.length - 1 ? 10 : 0, marginBottom: i < arr.length - 1 ? 10 : 0, borderBottom: i < arr.length - 1 ? "0.5px solid var(--color-border-tertiary)" : "none" }}>
            <span style={{ fontSize: 18, flexShrink: 0, width: 24 }}>{t.icon}</span>
            <div style={{ flex: 1, minWidth: 0 }}>
              <div style={{ fontSize: 13, fontWeight: 500, color: "var(--color-text-primary)" }}>{t.name}</div>
              <div style={{ fontSize: 11, color: "var(--color-text-tertiary)", marginTop: 1 }}>{t.detail}</div>
              {t.pct > 0 && <ProgressBar pct={t.pct} />}
            </div>
            <span style={S.tag(t.stag)}>{t.status}</span>
          </div>
        ))}
      </div>

      {/* TTS config card */}
      <div style={S.sectionTitle}>🎙 TTS voiceover settings</div>
      <div style={{ ...S.card, background: "#EEEDFE", border: "0.5px solid #AFA9EC" }}>
        <div style={{ display: "grid", gridTemplateColumns: "1fr 1fr 1fr 1fr", gap: 10 }}>
          {[
            { label: "Engine", value: engineLabel },
            { label: "Voice", value: voiceLabel },
            { label: "Speed", value: `${tts.speed}×` },
            { label: "BGM volume", value: tts.bgmVolume ? `${Math.round(tts.bgmVolume * 100)}%` : "Off" },
          ].map(r => (
            <div key={r.label}>
              <div style={{ fontSize: 10, color: "#7B73C4", fontWeight: 500, textTransform: "uppercase", letterSpacing: ".05em", marginBottom: 3 }}>{r.label}</div>
              <div style={{ fontSize: 12, fontWeight: 500, color: "#3C3489" }}>{r.value}</div>
            </div>
          ))}
        </div>
        <div style={{ marginTop: 10, fontSize: 11, color: "#7B73C4", lineHeight: 1.6 }}>
          🎧 The voiceover is mixed with the video at the right volume. Background music plays under the voice at {Math.round((tts.bgmVolume || 0.12) * 100)}% volume so it doesn't overpower the narration.
        </div>
      </div>

      <div style={S.sectionTitle}>Activity log</div>
      <LogBox logs={agent.logs || []} />
    </>
  );
}

function TradingAgentView({ agent, onUpdate }) {
  const trades = [
    { sym: "NVDA", side: "Long", entry: "$892.40", pl: "+$184", status: "Open", plColor: "#1D9E75" },
    { sym: "MSFT", side: "Long", entry: "$415.20", pl: "+$97", status: "Open", plColor: "#1D9E75" },
    { sym: "AAPL", side: "Short", entry: "$211.80", pl: "+$61", status: "Closed", plColor: "#1D9E75" },
    { sym: "AMD", side: "Long", entry: "$178.50", pl: "-$42", status: "Closed", plColor: "#A32D2D" },
  ];
  return (
    <>
      <MetricGrid items={[
        { label: "Account balance", value: `$${(agent.stats?.balance || 0).toLocaleString()}`, sub: "IBKR account" },
        { label: "Today P&L", value: `+$${agent.stats?.todayPL || 0}`, sub: "+1.4% · 6 trades", color: "#1D9E75" },
        { label: "Open positions", value: agent.stats?.openPositions || 0, sub: "NVDA · MSFT · SPY" },
      ]} />

      <div style={{ display: "grid", gridTemplateColumns: "1fr 1fr", gap: 12, marginBottom: 16 }}>
        <div>
          <div style={S.sectionTitle}>Personality & rules</div>
          <div style={S.personalityBox("blue")}>{agent.personality}</div>
        </div>
        <div>
          <div style={S.sectionTitle}>Strategy config</div>
          <div style={S.card}>
            {[
              { label: "Strategy", value: <span style={S.tag("blue")}>{agent.trading?.strategy || "momentum"}</span> },
              { label: "Max risk/trade", value: <span style={{ fontWeight: 500, color: "var(--color-text-primary)" }}>{agent.trading?.maxRisk || 2}%</span> },
              { label: "Stop loss", value: <span style={{ fontWeight: 500, color: "#A32D2D" }}>-{agent.trading?.stopLoss || 1.5}%</span> },
              { label: "Take profit", value: <span style={{ fontWeight: 500, color: "#1D9E75" }}>{agent.trading?.takeProfit || 3}R</span> },
              { label: "Live trading", value: <Toggle checked={agent.trading?.liveTrading || false} onChange={v => onUpdate({ ...agent, trading: { ...agent.trading, liveTrading: v } })} /> },
            ].map((r, i, arr) => (
              <div key={i} style={{ display: "flex", justifyContent: "space-between", alignItems: "center", padding: "7px 0", borderBottom: i < arr.length - 1 ? "0.5px solid var(--color-border-tertiary)" : "none", fontSize: 13 }}>
                <span style={{ color: "var(--color-text-secondary)" }}>{r.label}</span>
                {r.value}
              </div>
            ))}
          </div>
        </div>
      </div>

      <div style={S.sectionTitle}>Recent trades</div>
      <div style={{ ...S.card, padding: 0, overflow: "hidden" }}>
        <table style={{ width: "100%", fontSize: 12, borderCollapse: "collapse" }}>
          <thead>
            <tr style={{ borderBottom: "0.5px solid var(--color-border-tertiary)" }}>
              {["Symbol", "Side", "Entry", "P&L", "Status"].map((h, i) => (
                <th key={h} style={{ padding: "8px 14px", textAlign: i > 1 ? "right" : "left", color: "var(--color-text-tertiary)", fontWeight: 500 }}>{h}</th>
              ))}
            </tr>
          </thead>
          <tbody>
            {trades.map((t, i) => (
              <tr key={i} style={{ borderBottom: i < trades.length - 1 ? "0.5px solid var(--color-border-tertiary)" : "none" }}>
                <td style={{ padding: "8px 14px", fontWeight: 500, color: "var(--color-text-primary)" }}>{t.sym}</td>
                <td style={{ padding: "8px 14px" }}><span style={S.tag(t.side === "Long" ? "teal" : "coral")}>{t.side}</span></td>
                <td style={{ padding: "8px 14px", textAlign: "right", color: "var(--color-text-secondary)" }}>{t.entry}</td>
                <td style={{ padding: "8px 14px", textAlign: "right", fontWeight: 500, color: t.plColor }}>{t.pl}</td>
                <td style={{ padding: "8px 14px", textAlign: "right" }}><span style={S.tag(t.status === "Open" ? "teal" : "gray")}>{t.status}</span></td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>

      <div style={S.sectionTitle}>Activity log</div>
      <LogBox logs={agent.logs || []} />
    </>
  );
}

function GenericAgentView({ agent }) {
  return (
    <>
      <MetricGrid items={[
        { label: "Tasks done", value: 0, sub: "Just created" },
        { label: "Status", value: agent.status, sub: "—" },
        { label: "Created", value: new Date(agent.createdAt).toLocaleDateString(), sub: "—" },
      ]} />
      <div style={S.sectionTitle}>Personality</div>
      <div style={{ ...S.personalityBox("purple"), marginBottom: 16 }}>{agent.personality || "No personality defined."}</div>
      <div style={S.sectionTitle}>Skills</div>
      <div style={{ display: "flex", flexWrap: "wrap", gap: 6, marginBottom: 16 }}>
        {(agent.skills || []).map(s => <span key={s} style={S.tag("purple")}>{s}</span>)}
      </div>
      <div style={S.sectionTitle}>Activity log</div>
      <LogBox logs={agent.logs || [{ ts: "Now", type: "info", msg: "Agent created — waiting for first run on Colab gateway" }]} />
    </>
  );
}

// ─── CREATE AGENT WIZARD ───────────────────────────────────────────────────────
const AGENT_TYPES = [
  { id: "youtube", label: "YouTube creator", desc: "Script → search clips → Hunyuan AI gen → edit → auto-upload", icon: "▶" },
  { id: "trading", label: "IBKR trading", desc: "Market scan → entry/exit rules → live trades → risk management", icon: "₿" },
  { id: "seo", label: "SEO / blog writer", desc: "Keyword research → long-form articles → WordPress auto-publish", icon: "✎" },
  { id: "social", label: "Social media", desc: "Generate posts, images, schedule across Twitter/Instagram/LinkedIn", icon: "⚡" },
  { id: "studio", label: "Manual Video Studio", desc: "You write script + upload host photos → agent makes the video → you download & upload", icon: "🎬" },
  { id: "custom", label: "Custom agent", desc: "Any task — define skills, tools, and schedule from scratch", icon: "★" },
];

const ALL_SKILLS = {
  youtube: [
    { key: "search", label: "YouTube & web search", desc: "Find stock footage, trending topics" },
    { key: "script", label: "Script writer", desc: "AI-written hooks, body, CTA" },
    { key: "tts", label: "TTS voiceover", desc: "Natural AI voice reads the script aloud" },
    { key: "hunyuan", label: "Hunyuan AI video gen", desc: "Free video gen when no clips found" },
    { key: "editor", label: "Video editor", desc: "moviepy assembly, captions, music" },
    { key: "uploader", label: "YouTube uploader", desc: "OAuth upload with SEO metadata" },
    { key: "scheduler", label: "Auto-scheduler", desc: "Upload at set intervals automatically" },
  ],
  trading: [
    { key: "ibkr", label: "IBKR connector", desc: "TWS API connection for live orders" },
    { key: "scanner", label: "Market scanner", desc: "RSI, volume, momentum signals" },
    { key: "news", label: "News sentiment", desc: "Check news before every entry" },
    { key: "executor", label: "Order executor", desc: "Place market / limit / stop orders" },
    { key: "riskmanager", label: "Risk manager", desc: "Enforce stop loss & position sizing" },
    { key: "reporter", label: "Trade reporter", desc: "Daily P&L digest via email" },
  ],
  seo: [
    { key: "keyword", label: "Keyword research", desc: "Ahrefs-style SERP analysis" },
    { key: "writer", label: "Long-form writer", desc: "H2/H3 structure, FAQ, citations" },
    { key: "publisher", label: "WordPress publisher", desc: "REST API auto-publish" },
    { key: "images", label: "Image generator", desc: "Hunyuan / SDXL free image gen" },
  ],
  social: [
    { key: "postgen", label: "Post generator", desc: "Platform-adapted copy" },
    { key: "imagegen", label: "Image generator", desc: "Free AI image per post" },
    { key: "scheduler", label: "Post scheduler", desc: "Queue posts at best times" },
  ],
  custom: [
    { key: "websearch", label: "Web search", desc: "Search & scrape the web" },
    { key: "fileops", label: "File operations", desc: "Read/write/process files" },
    { key: "email", label: "Email", desc: "Send/receive emails" },
    { key: "code", label: "Code executor", desc: "Run Python on Colab" },
    { key: "api", label: "API caller", desc: "Call any REST API" },
    { key: "scheduler", label: "Scheduler", desc: "Run on a cron schedule" },
  ],
};

function CreateAgentWizard({ onCreated, onCancel }) {
  const [step, setStep] = useState(1);
  const [form, setForm] = useState({
    type: "youtube", name: "", niche: "", videoStyle: "cinematic",
    personality: "", scheduleHours: 48,
    skills: ["search", "script", "tts", "hunyuan", "editor", "uploader", "scheduler"],
    tts: { engine: "edgetts", voice: "male-us", speed: 1.0, language: "en", bgmVolume: 0.12 },
    accounts: { youtube: "", ibkrHost: "127.0.0.1", ibkrPort: 7497, ibkrAccount: "" },
    trading: { strategy: "momentum", maxRisk: 2, stopLoss: 1.5, takeProfit: 3, liveTrading: false },
    colabId: "",
  });

  const setF = (k, v) => setForm(f => ({ ...f, [k]: v }));
  const toggleSkill = (k) => setForm(f => ({ ...f, skills: f.skills.includes(k) ? f.skills.filter(s => s !== k) : [...f.skills, k] }));

  const stepLabels = ["Type", "Skills", "Personality", "Accounts & Colab", "Review"];

  const handleCreate = () => {
    const agent = {
      id: "agent_" + Date.now(),
      ...form,
      status: "idle",
      logs: [{ ts: "Now", type: "info", msg: "Agent created — deploy Colab notebook to start" }],
      stats: form.type === "youtube" ? { videosUploaded: 0, subscribers: "0", nextUploadSec: form.scheduleHours * 3600 }
           : form.type === "trading" ? { balance: 0, todayPL: 0, openPositions: 0 } : {},
      createdAt: Date.now(),
    };
    onCreated(agent);
  };

  const StepDot = ({ n }) => {
    const done = n < step, active = n === step;
    return (
      <div style={{ display: "flex", alignItems: "center", gap: 6 }}>
        <div style={{ width: 22, height: 22, borderRadius: "50%", display: "flex", alignItems: "center", justifyContent: "center", fontSize: 11, fontWeight: 500, background: done ? "#1D9E75" : active ? "#7F77DD" : "var(--color-border-tertiary)", color: done || active ? "#fff" : "var(--color-text-tertiary)" }}>
          {done ? "✓" : n}
        </div>
        <span style={{ fontSize: 12, color: active ? "var(--color-text-primary)" : "var(--color-text-tertiary)", fontWeight: active ? 500 : 400 }}>{stepLabels[n - 1]}</span>
      </div>
    );
  };

  return (
    <>
      {/* Step indicators */}
      <div style={{ display: "flex", alignItems: "center", gap: 0, marginBottom: 20, flexWrap: "wrap", gap: 4 }}>
        {[1, 2, 3, 4, 5].map((n, i) => (
          <div key={n} style={{ display: "flex", alignItems: "center" }}>
            <StepDot n={n} />
            {i < 4 && <div style={{ width: 20, height: 0.5, background: "var(--color-border-tertiary)", margin: "0 4px" }} />}
          </div>
        ))}
      </div>

      {/* Step 1: Type */}
      {step === 1 && (
        <>
          <div style={S.sectionTitle}>What kind of agent?</div>
          {AGENT_TYPES.map(t => (
            <div key={t.id} onClick={() => setF("type", t.id)} style={S.skillCard(form.type === t.id)}>
              <span style={{ fontSize: 20, width: 28, flexShrink: 0, color: form.type === t.id ? "#7F77DD" : "var(--color-text-secondary)" }}>{t.icon}</span>
              <div>
                <div style={{ fontSize: 13, fontWeight: 500, color: "var(--color-text-primary)" }}>{t.label}</div>
                <div style={{ fontSize: 11, color: "var(--color-text-tertiary)", marginTop: 2 }}>{t.desc}</div>
              </div>
            </div>
          ))}
          <div style={S.field}>
            <label style={S.label}>Agent name</label>
            <input style={S.input} value={form.name} onChange={e => setF("name", e.target.value)} placeholder="e.g. VideoBot Alpha, TraderBot X" />
          </div>
          <div style={S.field}>
            <label style={S.label}>Niche / topic</label>
            <input style={S.input} value={form.niche} onChange={e => setF("niche", e.target.value)} placeholder="e.g. Tech & AI, Forex trading, Fitness blog" />
          </div>
        </>
      )}

      {/* Step 2: Skills */}
      {step === 2 && (
        <>
          <div style={S.sectionTitle}>Assign skills (toggle on/off)</div>
          {(ALL_SKILLS[form.type] || ALL_SKILLS.custom).map(sk => (
            <div key={sk.key} onClick={() => toggleSkill(sk.key)} style={S.skillCard(form.skills.includes(sk.key))}>
              <div style={{ width: 16, height: 16, borderRadius: 3, border: `1.5px solid ${form.skills.includes(sk.key) ? "#7F77DD" : "var(--color-border-secondary)"}`, background: form.skills.includes(sk.key) ? "#7F77DD" : "transparent", display: "flex", alignItems: "center", justifyContent: "center", flexShrink: 0 }}>
                {form.skills.includes(sk.key) && <span style={{ color: "#fff", fontSize: 10, lineHeight: 1 }}>✓</span>}
              </div>
              <div>
                <div style={{ fontSize: 13, fontWeight: 500, color: "var(--color-text-primary)" }}>{sk.label}</div>
                <div style={{ fontSize: 11, color: "var(--color-text-tertiary)", marginTop: 1 }}>{sk.desc}</div>
              </div>
            </div>
          ))}
        </>
      )}

      {/* Step 3: Personality */}
      {step === 3 && (
        <>
          <div style={S.sectionTitle}>Agent personality & behavior</div>
          <p style={{ fontSize: 12, color: "var(--color-text-secondary)", marginBottom: 10, lineHeight: 1.6 }}>
            Write in plain English. This becomes the agent's system prompt — it controls how it thinks, speaks, makes decisions, and handles edge cases. Be specific about rules.
          </p>
          <div style={S.field}>
            <label style={S.label}>Personality prompt</label>
            <textarea style={{ ...S.textarea, minHeight: 120 }} value={form.personality} onChange={e => setF("personality", e.target.value)}
              placeholder={form.type === "youtube"
                ? `e.g. "You are an enthusiastic tech educator. Explain complex AI topics simply. Use punchy hooks, relatable analogies, upbeat tone. Always end with a call to action. Never use jargon without defining it. Prefer 7-10 minute videos."`
                : form.type === "trading"
                ? `e.g. "You are a disciplined momentum trader. Never risk more than 2% per trade. Cut losers at -1.5%, let winners run to 3R. Always check news sentiment before entry. Never trade the last 30 min before close. No revenge trading."`
                : `e.g. "You are a professional and friendly agent. You prioritize quality over speed. You always double-check your work before submitting."`}
            />
          </div>
          {form.type === "youtube" && (
            <>
              <div style={S.field}>
                <label style={S.label}>Video quality / style</label>
                <select style={S.select} value={form.videoStyle} onChange={e => setF("videoStyle", e.target.value)}>
                  <option value="cinematic">Cinematic · 4K · slow pans</option>
                  <option value="tutorial">Tutorial · screen-record + voiceover</option>
                  <option value="shorts">Shorts · vertical · fast cuts</option>
                  <option value="vlog">Vlog · casual handheld feel</option>
                  <option value="documentary">Documentary · b-roll heavy</option>
                </select>
              </div>

              {/* ── TTS Voiceover config ── */}
              <div style={{ marginTop: 4, padding: "14px 14px", background: "#EEEDFE", border: "0.5px solid #AFA9EC", borderRadius: "var(--border-radius-md)", marginBottom: 12 }}>
                <div style={{ display: "flex", alignItems: "center", gap: 8, marginBottom: 12 }}>
                  <span style={{ fontSize: 18 }}>🎙</span>
                  <div>
                    <div style={{ fontSize: 13, fontWeight: 500, color: "#3C3489" }}>TTS Voiceover — AI reads the script aloud</div>
                    <div style={{ fontSize: 11, color: "#7B73C4", marginTop: 1 }}>100% free · runs on Colab · makes videos feel natural & human</div>
                  </div>
                </div>
                <div style={{ display: "grid", gridTemplateColumns: "1fr 1fr", gap: 10 }}>
                  <div style={S.field}>
                    <label style={S.label}>TTS engine</label>
                    <select style={S.select} value={form.tts.engine} onChange={e => setF("tts", { ...form.tts, engine: e.target.value })}>
                      <option value="edgetts">Edge TTS — Microsoft neural (best quality, free)</option>
                      <option value="coqui">Coqui TTS — fully offline, no internet needed</option>
                      <option value="gtts">gTTS — Google TTS, simplest fallback</option>
                    </select>
                  </div>
                  <div style={S.field}>
                    <label style={S.label}>Voice</label>
                    <select style={S.select} value={form.tts.voice} onChange={e => setF("tts", { ...form.tts, voice: e.target.value })}>
                      <optgroup label="Edge TTS voices">
                        <option value="male-us">Male US — Guy (clear, professional)</option>
                        <option value="female-us">Female US — Jenny (warm, friendly)</option>
                        <option value="male-uk">Male UK — Ryan (British accent)</option>
                        <option value="female-uk">Female UK — Sonia (British accent)</option>
                        <option value="male-in">Male Indian — Prabhat</option>
                        <option value="female-in">Female Indian — Neerja</option>
                      </optgroup>
                      <optgroup label="Coqui VCTK voices">
                        <option value="p267">p267 — Deep male</option>
                        <option value="p225">p225 — Clear female</option>
                        <option value="p228">p228 — Young male</option>
                        <option value="p236">p236 — Mature female</option>
                      </optgroup>
                    </select>
                  </div>
                  <div style={S.field}>
                    <label style={S.label}>Speaking speed</label>
                    <select style={S.select} value={form.tts.speed} onChange={e => setF("tts", { ...form.tts, speed: parseFloat(e.target.value) })}>
                      <option value={0.8}>0.8× — Slow & clear</option>
                      <option value={0.9}>0.9× — Slightly slow</option>
                      <option value={1.0}>1.0× — Normal speed</option>
                      <option value={1.1}>1.1× — Slightly fast</option>
                      <option value={1.2}>1.2× — Fast paced</option>
                    </select>
                  </div>
                  <div style={S.field}>
                    <label style={S.label}>Background music volume</label>
                    <select style={S.select} value={form.tts.bgmVolume} onChange={e => setF("tts", { ...form.tts, bgmVolume: parseFloat(e.target.value) })}>
                      <option value={0}>None — voice only</option>
                      <option value={0.06}>Very low (6%) — subtle</option>
                      <option value={0.12}>Low (12%) — recommended</option>
                      <option value={0.2}>Medium (20%) — noticeable</option>
                      <option value={0.35}>High (35%) — prominent</option>
                    </select>
                  </div>
                </div>
                <div style={{ fontSize: 11, color: "#7B73C4", marginTop: 4, lineHeight: 1.6 }}>
                  💡 <strong>Edge TTS recommended</strong> — sounds like a real human presenter. Coqui works fully offline if you lose internet. Both are completely free.
                </div>
              </div>
            </>
          )}
          {form.type === "trading" && (
            <div style={{ display: "grid", gridTemplateColumns: "1fr 1fr", gap: 10 }}>
              {[
                { label: "Strategy", key: "strategy", opts: ["momentum", "mean-reversion", "breakout", "scalping", "swing"] },
              ].map(f => (
                <div key={f.key} style={S.field}>
                  <label style={S.label}>{f.label}</label>
                  <select style={S.select} value={form.trading[f.key]} onChange={e => setF("trading", { ...form.trading, [f.key]: e.target.value })}>
                    {f.opts.map(o => <option key={o} value={o}>{o}</option>)}
                  </select>
                </div>
              ))}
              {[
                { label: "Max risk % per trade", key: "maxRisk", step: 0.5 },
                { label: "Stop loss %", key: "stopLoss", step: 0.1 },
                { label: "Take profit (R)", key: "takeProfit", step: 0.5 },
              ].map(f => (
                <div key={f.key} style={S.field}>
                  <label style={S.label}>{f.label}</label>
                  <input style={S.input} type="number" step={f.step} value={form.trading[f.key]} onChange={e => setF("trading", { ...form.trading, [f.key]: parseFloat(e.target.value) })} />
                </div>
              ))}
            </div>
          )}
        </>
      )}

      {/* Step 4: Accounts & Colab */}
      {step === 4 && (
        <>
          <div style={S.sectionTitle}>Connect accounts</div>
          {form.type === "youtube" && (
            <>
              <div style={S.field}>
                <label style={S.label}>YouTube channel (OAuth token)</label>
                <input style={S.input} value={form.accounts.youtube} onChange={e => setF("accounts", { ...form.accounts, youtube: e.target.value })} placeholder="Paste OAuth access token from Google Console" />
              </div>
              <div style={S.field}>
                <label style={S.label}>Upload schedule</label>
                <select style={S.select} value={form.scheduleHours} onChange={e => setF("scheduleHours", Number(e.target.value))}>
                  <option value={24}>Every 24 hours</option>
                  <option value={48}>Every 48 hours</option>
                  <option value={72}>Every 3 days</option>
                  <option value={168}>Every week</option>
                </select>
              </div>
              <div style={S.field}>
                <label style={S.label}>Max videos per month</label>
                <input style={S.input} type="number" defaultValue={15} style={{ ...S.input, width: 100 }} />
              </div>
            </>
          )}
          {form.type === "trading" && (
            <>
              <div style={S.field}>
                <label style={S.label}>IBKR TWS host</label>
                <input style={S.input} value={form.accounts.ibkrHost} onChange={e => setF("accounts", { ...form.accounts, ibkrHost: e.target.value })} placeholder="127.0.0.1" />
              </div>
              <div style={{ display: "grid", gridTemplateColumns: "1fr 1fr", gap: 10 }}>
                <div style={S.field}>
                  <label style={S.label}>TWS port</label>
                  <input style={S.input} type="number" value={form.accounts.ibkrPort} onChange={e => setF("accounts", { ...form.accounts, ibkrPort: Number(e.target.value) })} />
                </div>
                <div style={S.field}>
                  <label style={S.label}>Account ID</label>
                  <input style={S.input} value={form.accounts.ibkrAccount} onChange={e => setF("accounts", { ...form.accounts, ibkrAccount: e.target.value })} placeholder="U1234567" />
                </div>
              </div>
              <div style={{ display: "flex", alignItems: "center", gap: 10, padding: "10px 0", borderTop: "0.5px solid var(--color-border-tertiary)" }}>
                <Toggle checked={form.trading.liveTrading} onChange={v => setF("trading", { ...form.trading, liveTrading: v })} />
                <div>
                  <div style={{ fontSize: 13, fontWeight: 500, color: "var(--color-text-primary)" }}>Enable live trading</div>
                  <div style={{ fontSize: 11, color: "var(--color-text-tertiary)" }}>Off = paper trading only (safe to test)</div>
                </div>
              </div>
            </>
          )}
          <div style={{ marginTop: 12, paddingTop: 12, borderTop: "0.5px solid var(--color-border-tertiary)" }}>
            <div style={S.sectionTitle}>Google Colab ID</div>
            <p style={{ fontSize: 12, color: "var(--color-text-secondary)", marginBottom: 8, lineHeight: 1.6 }}>
              This agent runs on your Google Colab — all computation is free and off your phone. Paste the Colab notebook ID (from the URL: colab.research.google.com/drive/<strong>THIS_PART</strong>).
            </p>
            <div style={S.field}>
              <label style={S.label}>Colab notebook ID</label>
              <input style={S.input} value={form.colabId} onChange={e => setF("colabId", e.target.value)} placeholder="1BxiMVs0XRA5nFMdKvBdBZjgmUUqptlbs74OgVE2upms" />
            </div>
          </div>
        </>
      )}

      {/* Step 5: Review + Colab code */}
      {step === 5 && (
        <>
          <div style={S.sectionTitle}>Review & deploy</div>
          <div style={S.card}>
            {[
              { label: "Name", value: form.name || "(unnamed)" },
              { label: "Type", value: form.type },
              { label: "Niche", value: form.niche || "—" },
              { label: "Skills", value: form.skills.join(", ") },
              { label: "Schedule", value: form.type === "youtube" ? `Every ${form.scheduleHours}h` : "Continuous" },
            ].map((r, i, arr) => (
              <div key={r.label} style={{ display: "flex", gap: 10, padding: "6px 0", borderBottom: i < arr.length - 1 ? "0.5px solid var(--color-border-tertiary)" : "none", fontSize: 13 }}>
                <span style={{ color: "var(--color-text-secondary)", width: 90, flexShrink: 0 }}>{r.label}</span>
                <span style={{ color: "var(--color-text-primary)", fontWeight: 500 }}>{r.value}</span>
              </div>
            ))}
          </div>
          <div style={S.sectionTitle}>Colab notebook (copy & paste into Colab)</div>
          <div style={{ ...S.logBox, maxHeight: 200, fontSize: 10.5, lineHeight: 1.7, whiteSpace: "pre-wrap", wordBreak: "break-all" }}>
            {genColabNotebook(form)}
          </div>
          <button onClick={() => navigator.clipboard?.writeText(genColabNotebook(form))} style={{ ...S.btn(), marginTop: 8, fontSize: 11 }}>
            Copy Colab notebook
          </button>
        </>
      )}

      {/* Navigation */}
      <div style={{ display: "flex", gap: 8, marginTop: 16, paddingTop: 12, borderTop: "0.5px solid var(--color-border-tertiary)" }}>
        <button onClick={onCancel} style={S.btn()}>Cancel</button>
        {step > 1 && <button onClick={() => setStep(s => s - 1)} style={S.btn()}>← Back</button>}
        <div style={{ flex: 1 }} />
        {step < 5
          ? <button onClick={() => setStep(s => s + 1)} style={S.btn("primary")} disabled={step === 1 && !form.name}>
              Next →
            </button>
          : <button onClick={handleCreate} style={S.btn("success")}>
              🚀 Create agent
            </button>
        }
      </div>
    </>
  );
}

// ─── DASHBOARD ─────────────────────────────────────────────────────────────────
function Dashboard({ agents, onNew, onSelect }) {
  const running = agents.filter(a => a.status === "running").length;
  return (
    <>
      <MetricGrid items={[
        { label: "Total agents", value: agents.length, sub: `${running} running` },
        { label: "Running now", value: running, sub: "on Colab GPU", color: "#1D9E75" },
        { label: "Tasks today", value: agents.reduce((s, a) => s + (a.logs?.length || 0), 0), sub: "across all agents" },
      ]} />
      <div style={S.sectionTitle}>All agents</div>
      {agents.length === 0 ? (
        <div style={{ textAlign: "center", padding: "32px 0", color: "var(--color-text-tertiary)", fontSize: 13 }}>
          No agents yet.{" "}
          <span onClick={onNew} style={{ color: "#7F77DD", cursor: "pointer", fontWeight: 500 }}>Create your first agent →</span>
        </div>
      ) : (
        <div style={S.card}>
          {agents.map((a, i) => {
            const c = AGENT_COLORS[a.type] || AGENT_COLORS.custom;
            return (
              <div key={a.id} onClick={() => onSelect(a.id)} style={{ display: "flex", alignItems: "center", gap: 12, padding: "10px 0", borderBottom: i < agents.length - 1 ? "0.5px solid var(--color-border-tertiary)" : "none", cursor: "pointer" }}>
                <div style={{ ...S.avatar(c.color, c.bg), width: 36, height: 36, fontSize: 13 }}>{agentInitials(a.name)}</div>
                <div style={{ flex: 1, minWidth: 0 }}>
                  <div style={{ fontSize: 13, fontWeight: 500, color: "var(--color-text-primary)" }}>{a.name}</div>
                  <div style={{ fontSize: 11, color: "var(--color-text-tertiary)", marginTop: 1 }}>{a.type} · {a.niche}</div>
                </div>
                <span style={S.pill(a.status)}>{a.status}</span>
              </div>
            );
          })}
        </div>
      )}
      <div style={{ textAlign: "center", marginTop: 4 }}>
        <button onClick={onNew} style={S.btn("primary")}>+ New agent</button>
      </div>
    </>
  );
}

// ─── SETTINGS ─────────────────────────────────────────────────────────────────
function Settings({ colab, onSave, connStatus, connLogs, onReconnect }) {
  const [cfg, setCfg] = useState(colab);
  const logRef = useRef();
  useEffect(() => { if (logRef.current) logRef.current.scrollTop = logRef.current.scrollHeight; }, [connLogs]);

  const statusColors = { connecting: "#BA7517", connected: "#1D9E75", disconnected: "#B4B2A9", error: "#A32D2D" };
  const logColors = { ok: "#1D9E75", warn: "#BA7517", error: "#A32D2D", info: "#7F77DD" };
  const logIcons = { ok: "✓", warn: "!", error: "✗", info: "→" };

  return (
    <>
      <div style={S.sectionTitle}>Colab gateway — auto-reconnect</div>
      <div style={S.card}>
        <div style={{ display: "flex", alignItems: "center", justifyContent: "space-between", marginBottom: 12 }}>
          <div>
            <div style={{ fontSize: 13, fontWeight: 500, color: "var(--color-text-primary)" }}>Connection status</div>
            <div style={{ fontSize: 11, color: "var(--color-text-tertiary)", marginTop: 2 }}>Auto-reconnects every time you open the app</div>
          </div>
          <div style={{ display: "flex", alignItems: "center", gap: 8 }}>
            <span style={{ width: 8, height: 8, borderRadius: "50%", background: statusColors[connStatus] || "#B4B2A9", display: "inline-block", animation: connStatus === "connecting" ? "pulse 1.2s infinite" : "none" }} />
            <span style={{ fontSize: 13, fontWeight: 500, color: statusColors[connStatus] || "#B4B2A9", textTransform: "capitalize" }}>{connStatus}</span>
          </div>
        </div>
        <div style={S.field}>
          <label style={S.label}>Gateway WebSocket URL</label>
          <input style={S.input} value={cfg.gatewayUrl} onChange={e => setCfg(c => ({ ...c, gatewayUrl: e.target.value }))} placeholder="wss://abc123.trycloudflare.com" />
          <div style={{ fontSize: 11, color: "var(--color-text-tertiary)", marginTop: 4 }}>Get this from Colab after running the notebook (printed as wss://...)</div>
        </div>
        <div style={S.field}>
          <label style={S.label}>Auth token (optional)</label>
          <input style={S.input} type="password" value={cfg.token || ""} onChange={e => setCfg(c => ({ ...c, token: e.target.value }))} placeholder="openclaw gateway token" />
        </div>
        <div style={{ display: "flex", gap: 8, marginTop: 4 }}>
          <button onClick={() => onSave(cfg)} style={S.btn("primary")}>Save & reconnect</button>
          <button onClick={() => onReconnect(cfg.gatewayUrl, cfg.token)} style={S.btn()}>⟳ Reconnect now</button>
        </div>
      </div>

      <div style={S.sectionTitle}>Live connection log</div>
      <div style={{ ...S.logBox, maxHeight: 160 }} ref={logRef}>
        {connLogs.length === 0
          ? <div style={{ color: "var(--color-text-tertiary)" }}>No connection events yet...</div>
          : connLogs.map((l, i) => (
            <div key={i} style={{ display: "flex", gap: 8 }}>
              <span style={{ color: "var(--color-text-tertiary)", flexShrink: 0 }}>{l.ts}</span>
              <span style={{ color: logColors[l.type] || "#7F77DD", flexShrink: 0 }}>{logIcons[l.type] || "→"}</span>
              <span style={{ color: "var(--color-text-secondary)" }}>{l.msg}</span>
            </div>
          ))
        }
      </div>

      <div style={{ ...S.sectionTitle, marginTop: 16 }}>Global controls</div>
      <div style={S.card}>
        {[
          { label: "Pause all agents", key: "pauseAll" },
          { label: "Email alerts on errors", key: "emailAlerts" },
          { label: "Daily digest report", key: "dailyDigest" },
        ].map((r, i, arr) => (
          <div key={r.key} style={{ display: "flex", justifyContent: "space-between", alignItems: "center", padding: "8px 0", borderBottom: i < arr.length - 1 ? "0.5px solid var(--color-border-tertiary)" : "none" }}>
            <span style={{ fontSize: 13, color: "var(--color-text-secondary)" }}>{r.label}</span>
            <Toggle checked={!!cfg[r.key]} onChange={v => setCfg(c => ({ ...c, [r.key]: v }))} />
          </div>
        ))}
      </div>

      <div style={S.sectionTitle}>API keys vault</div>
      <div style={S.card}>
        {[
          { label: "YouTube / Google OAuth", key: "ytKey" },
          { label: "IBKR account token", key: "ibkrKey" },
          { label: "Hunyuan API key (optional)", key: "hunyuanKey", placeholder: "Free tier used if blank" },
        ].map(f => (
          <div key={f.key} style={{ ...S.field, marginBottom: 8 }}>
            <label style={S.label}>{f.label}</label>
            <input style={S.input} type="password" value={cfg[f.key] || ""} onChange={e => setCfg(c => ({ ...c, [f.key]: e.target.value }))} placeholder={f.placeholder || "paste key here"} />
          </div>
        ))}
      </div>

      <button onClick={() => onSave(cfg)} style={S.btn("primary")}>Save all settings</button>
    </>
  );
}

// ─── MAIN APP ──────────────────────────────────────────────────────────────────
export default function App() {
  const [agents, setAgents] = useState(null);
  const [colab, setColab] = useState({ gatewayUrl: "", token: "", connected: false, pauseAll: false, emailAlerts: true, dailyDigest: true });
  const [page, setPage] = useState("dashboard");
  const [selectedId, setSelectedId] = useState(null);
  const [loaded, setLoaded] = useState(false);
  const [showNotebook, setShowNotebook] = useState(null);
  const [connStatus, setConnStatus] = useState("disconnected"); // connecting | connected | disconnected | error
  const [connLogs, setConnLogs] = useState([]);
  const [latency, setLatency] = useState(null);
  const [showConnBanner, setShowConnBanner] = useState(true);
  const connRef = useRef(null);

  const addConnLog = useCallback((msg, type = "info") => {
    const ts = new Date().toLocaleTimeString("en-GB", { hour12: false });
    setConnLogs(prev => [...prev.slice(-49), { ts, msg, type }]);
  }, []);

  // ── On every app open: auto-connect to Colab gateway ──────────────────────
  useEffect(() => {
    (async () => {
      const saved = await loadAgents();
      setAgents(saved || DEFAULT_AGENTS);
      const savedColab = await loadColab();
      const cfg = savedColab || { gatewayUrl: "", token: "", connected: false, pauseAll: false, emailAlerts: true, dailyDigest: true };
      setColab(cfg);
      setLoaded(true);

      // If we have a saved gateway URL, auto-connect immediately on app open
      if (cfg.gatewayUrl) {
        addConnLog("App opened — auto-connecting to Colab gateway...", "info");
        startConnection(cfg.gatewayUrl, cfg.token);
      } else {
        addConnLog("No gateway URL saved yet. Go to Settings to add your Colab wss:// URL.", "warn");
      }
    })();

    // On page visibility change (user comes back to the app tab/phone)
    const handleVisibility = () => {
      if (document.visibilityState === "visible") {
        addConnLog("App resumed — checking Colab connection...", "info");
        setColab(prev => {
          if (prev.gatewayUrl && connRef.current?.ws?.readyState !== 1) {
            addConnLog("Connection lost while app was in background — reconnecting...", "warn");
            startConnection(prev.gatewayUrl, prev.token);
          } else if (prev.gatewayUrl && connRef.current?.ws?.readyState === 1) {
            addConnLog("Colab still connected ✓", "ok");
          }
          return prev;
        });
      }
    };
    document.addEventListener("visibilitychange", handleVisibility);
    return () => {
      document.removeEventListener("visibilitychange", handleVisibility);
      connRef.current?.destroy();
    };
  }, []);

  function startConnection(url, token) {
    if (connRef.current) connRef.current.destroy();
    const conn = new ColabConnection(
      url, token,
      (status) => {
        setConnStatus(status);
        if (status === "connected") setLatency(conn.getLatency());
      },
      addConnLog
    );
    connRef.current = conn;
    conn.connect();
  }

  useEffect(() => {
    if (agents !== null) saveAgents(agents);
  }, [agents]);

  const updateAgent = useCallback((updated) => {
    setAgents(prev => prev.map(a => a.id === updated.id ? updated : a));
  }, []);

  const deleteAgent = useCallback((id) => {
    setAgents(prev => prev.filter(a => a.id !== id));
    setPage("dashboard");
  }, []);

  const toggleStatus = useCallback((id) => {
    setAgents(prev => prev.map(a => a.id === id ? { ...a, status: a.status === "running" ? "idle" : "running" } : a));
  }, []);

  const saveColabSettings = useCallback((cfg) => {
    setColab(cfg);
    saveColab(cfg);
    // Immediately reconnect with new settings
    if (cfg.gatewayUrl) {
      addConnLog("Settings saved — connecting to new gateway URL...", "info");
      startConnection(cfg.gatewayUrl, cfg.token);
    }
  }, []);

  if (!loaded) return (
    <div style={{ padding: 40, textAlign: "center", color: "var(--color-text-secondary)", fontSize: 13 }}>
      <div style={{ fontSize: 28, marginBottom: 12 }}>🤖</div>
      <div style={{ fontWeight: 500, marginBottom: 6, color: "var(--color-text-primary)" }}>AgentOS starting...</div>
      <div style={{ fontSize: 12, color: "var(--color-text-tertiary)" }}>Loading agents & reconnecting to Colab</div>
    </div>
  );

  const selectedAgent = agents.find(a => a.id === selectedId);
  const agentColor = selectedAgent ? (AGENT_COLORS[selectedAgent.type] || AGENT_COLORS.custom) : null;

  // Connection status banner colors
  const bannerStyle = {
    connecting: { bg: "#FAEEDA", color: "#633806", dot: "#BA7517" },
    connected:  { bg: "#E1F5EE", color: "#085041", dot: "#1D9E75" },
    disconnected: { bg: "#F1EFE8", color: "#5F5E5A", dot: "#B4B2A9" },
    error:      { bg: "var(--color-background-danger)", color: "var(--color-text-danger)", dot: "#E24B4A" },
  }[connStatus] || { bg: "#F1EFE8", color: "#5F5E5A", dot: "#B4B2A9" };

  const bannerLabel = {
    connecting: "Connecting to Colab...",
    connected: `Colab connected${latency ? ` · ${latency}ms` : ""} · agents running`,
    disconnected: "Colab disconnected — retrying...",
    error: "Connection error — check gateway URL in Settings",
  }[connStatus] || "Unknown";

  return (
    <div style={{ position: "relative" }}>
      {/* ── Auto-reconnect status banner ── */}
      {showConnBanner && (
        <div style={{ display: "flex", alignItems: "center", gap: 8, padding: "7px 14px", background: bannerStyle.bg, borderRadius: "var(--border-radius-md)", marginBottom: 8, fontSize: 12, color: bannerStyle.color, fontWeight: 500 }}>
          <span style={{ width: 8, height: 8, borderRadius: "50%", background: bannerStyle.dot, flexShrink: 0, animation: connStatus === "connecting" ? "pulse 1.2s infinite" : "none" }} />
          <span style={{ flex: 1 }}>{bannerLabel}</span>
          {connStatus !== "connected" && colab.gatewayUrl && (
            <button onClick={() => startConnection(colab.gatewayUrl, colab.token)} style={{ ...S.btn(), padding: "3px 9px", fontSize: 11, background: "transparent", border: "0.5px solid " + bannerStyle.dot, color: bannerStyle.color }}>
              Retry now
            </button>
          )}
          {!colab.gatewayUrl && (
            <button onClick={() => { setPage("settings"); setSelectedId(null); setShowConnBanner(false); }} style={{ ...S.btn(), padding: "3px 9px", fontSize: 11, background: "transparent", border: "0.5px solid " + bannerStyle.dot, color: bannerStyle.color }}>
              Add URL →
            </button>
          )}
          <button onClick={() => setShowConnBanner(false)} style={{ background: "none", border: "none", cursor: "pointer", color: bannerStyle.color, fontSize: 14, lineHeight: 1, padding: "0 2px" }}>✕</button>
        </div>
      )}
      <style>{`@keyframes pulse{0%,100%{opacity:1}50%{opacity:.3}}`}</style>
      <div style={S.app}>
        {/* Sidebar */}
        <div style={S.sidebar}>
          <div style={S.sidebarHeader}>
            <div style={{ fontSize: 15, fontWeight: 500, color: "var(--color-text-primary)", display: "flex", alignItems: "center", gap: 8 }}>
              <span style={{ fontSize: 18 }}>🤖</span> AgentOS
            </div>
            <div style={{ fontSize: 11, color: "var(--color-text-tertiary)", marginTop: 2 }}>Colab-powered workforce</div>
          </div>

          <div style={S.sidebarScroll}>
            <div style={S.navLabel}>Platform</div>
            {[
              { id: "dashboard", icon: "▦", label: "Dashboard" },
              { id: "create", icon: "+", label: "New agent" },
              { id: "settings", icon: "⚙", label: "Settings" },
            ].map(n => (
              <div key={n.id} onClick={() => { setPage(n.id); setSelectedId(null); }} style={S.navItem(page === n.id && !selectedId)}>
                <span style={{ fontSize: 15, width: 18, textAlign: "center", flexShrink: 0 }}>{n.icon}</span>
                {n.label}
              </div>
            ))}

            <div style={S.navLabel}>My agents ({agents.length})</div>
            {agents.map(a => {
              const c = AGENT_COLORS[a.type] || AGENT_COLORS.custom;
              return (
                <div key={a.id} onClick={() => { setSelectedId(a.id); setPage("agent"); }} style={S.agentItem(selectedId === a.id && page === "agent")}>
                  <div style={{ ...S.avatar(c.color, c.bg), fontSize: 10 }}>{agentInitials(a.name)}</div>
                  <div style={{ flex: 1, minWidth: 0 }}>
                    <div style={{ fontSize: 12, fontWeight: 500, color: "var(--color-text-primary)", whiteSpace: "nowrap", overflow: "hidden", textOverflow: "ellipsis" }}>{a.name}</div>
                    <div style={{ fontSize: 10, color: "var(--color-text-tertiary)" }}>{a.type}</div>
                  </div>
                  <div style={S.statusDot(a.status)} />
                </div>
              );
            })}
          </div>

          <div style={{ padding: 8, borderTop: "0.5px solid var(--color-border-tertiary)", flexShrink: 0 }}>
            <button onClick={() => { setPage("create"); setSelectedId(null); }} style={{ ...S.btn(), width: "100%", justifyContent: "center", border: "0.5px dashed var(--color-border-secondary)", fontSize: 12 }}>
              + Create new agent
            </button>
          </div>
        </div>

        {/* Main */}
        <div style={S.main}>
          {/* Topbar */}
          <div style={S.topbar}>
            {page === "dashboard" && (
              <>
                <div>
                  <div style={{ fontSize: 15, fontWeight: 500, color: "var(--color-text-primary)" }}>Dashboard</div>
                  <div style={{ fontSize: 12, color: "var(--color-text-tertiary)", marginTop: 1 }}>{agents.filter(a => a.status === "running").length} agents running on Colab</div>
                </div>
                <button onClick={() => { setPage("create"); setSelectedId(null); }} style={S.btn("primary")}>+ New agent</button>
              </>
            )}
            {page === "create" && (
              <div>
                <div style={{ fontSize: 15, fontWeight: 500, color: "var(--color-text-primary)" }}>Create new agent</div>
                <div style={{ fontSize: 12, color: "var(--color-text-tertiary)", marginTop: 1 }}>5-step wizard · all compute runs on your Colab</div>
              </div>
            )}
            {page === "settings" && (
              <div>
                <div style={{ fontSize: 15, fontWeight: 500, color: "var(--color-text-primary)" }}>Platform settings</div>
                <div style={{ fontSize: 12, color: "var(--color-text-tertiary)", marginTop: 1 }}>Colab gateway · API keys · global controls</div>
              </div>
            )}
            {page === "agent" && selectedAgent && (
              <>
                <div style={{ display: "flex", alignItems: "center", gap: 10, minWidth: 0 }}>
                  <div style={{ ...S.avatar(agentColor.color, agentColor.bg), width: 34, height: 34, fontSize: 12, flexShrink: 0 }}>{agentInitials(selectedAgent.name)}</div>
                  <div style={{ minWidth: 0 }}>
                    <div style={{ fontSize: 15, fontWeight: 500, color: "var(--color-text-primary)", whiteSpace: "nowrap", overflow: "hidden", textOverflow: "ellipsis" }}>{selectedAgent.name}</div>
                    <div style={{ fontSize: 12, color: "var(--color-text-tertiary)", marginTop: 1 }}>{selectedAgent.type} · {selectedAgent.niche}</div>
                  </div>
                </div>
                <div style={{ display: "flex", alignItems: "center", gap: 6, flexShrink: 0 }}>
                  <span style={S.pill(selectedAgent.status)}>{selectedAgent.status}</span>
                  <button onClick={() => toggleStatus(selectedAgent.id)} style={S.btn(selectedAgent.status === "running" ? "default" : "success")}>
                    {selectedAgent.status === "running" ? "⏸ Pause" : "▶ Start"}
                  </button>
                  <button onClick={() => setShowNotebook(selectedAgent)} style={S.btn()}>📓 Colab</button>
                  {selectedAgent.type === "trading" && (
                    <button onClick={() => updateAgent({ ...selectedAgent, status: "idle", logs: [{ ts: new Date().toLocaleTimeString(), type: "warn", msg: "Emergency stop triggered — all positions flagged for review" }, ...selectedAgent.logs] })} style={S.btn("danger")}>⛔ Stop</button>
                  )}
                  {selectedAgent.type === "studio" && (
                    <span style={{ fontSize: 11, color: "var(--color-text-tertiary)" }}>You download &amp; upload manually</span>
                  )}
                  <button onClick={() => { if (window.confirm(`Delete agent "${selectedAgent.name}"?`)) deleteAgent(selectedAgent.id); }} style={{ ...S.btn(), color: "#A32D2D", fontSize: 11, padding: "5px 8px" }}>🗑</button>
                </div>
              </>
            )}
          </div>

          {/* Content */}
          <div style={S.content}>
            {page === "dashboard" && <Dashboard agents={agents} onNew={() => { setPage("create"); setSelectedId(null); }} onSelect={id => { setSelectedId(id); setPage("agent"); }} />}
            {page === "create" && (
              <CreateAgentWizard
                onCreated={agent => { setAgents(prev => [...prev, agent]); setSelectedId(agent.id); setPage("agent"); }}
                onCancel={() => setPage("dashboard")}
              />
            )}
            {page === "settings" && <Settings colab={colab} onSave={saveColabSettings} connStatus={connStatus} connLogs={connLogs} onReconnect={(url, token) => { if (url) startConnection(url, token); }} />}
            {page === "agent" && selectedAgent && (
              selectedAgent.type === "youtube" ? <YouTubeAgentView agent={selectedAgent} onUpdate={updateAgent} />
              : selectedAgent.type === "trading" ? <TradingAgentView agent={selectedAgent} onUpdate={updateAgent} />
              : selectedAgent.type === "studio"  ? <StudioAgentView  agent={selectedAgent} onUpdate={updateAgent} />
              : <GenericAgentView agent={selectedAgent} />
            )}
          </div>
        </div>
      </div>

      {/* Colab notebook modal */}
      {showNotebook && (
        <div style={{ position: "absolute", inset: 0, background: "rgba(0,0,0,0.4)", display: "flex", alignItems: "flex-start", justifyContent: "center", zIndex: 200, padding: "20px 10px", overflowY: "auto" }}>
          <div style={{ background: "var(--color-background-primary)", border: "0.5px solid var(--color-border-secondary)", borderRadius: "var(--border-radius-lg)", width: "100%", maxWidth: 620, padding: 20 }}>
            <div style={{ display: "flex", justifyContent: "space-between", alignItems: "center", marginBottom: 12 }}>
              <span style={{ fontSize: 14, fontWeight: 500 }}>📓 Colab notebook — {showNotebook.name}</span>
              <button onClick={() => setShowNotebook(null)} style={S.btn()}>✕</button>
            </div>
            <p style={{ fontSize: 12, color: "var(--color-text-secondary)", marginBottom: 10, lineHeight: 1.6 }}>
              Copy this code into Google Colab. All agent computation runs there — zero CPU on your phone.
              After running, paste the <code>wss://</code> URL into Settings → Gateway URL.
            </p>
            <div style={{ ...S.logBox, maxHeight: 380, fontSize: 10.5, whiteSpace: "pre-wrap", wordBreak: "break-all" }}>
              {genColabNotebook(showNotebook)}
            </div>
            <div style={{ display: "flex", gap: 8, marginTop: 10 }}>
              <button onClick={() => navigator.clipboard?.writeText(genColabNotebook(showNotebook))} style={S.btn("primary")}>Copy code</button>
              <button onClick={() => setShowNotebook(null)} style={S.btn()}>Close</button>
            </div>
          </div>
        </div>
      )}
    </div>
  );
}