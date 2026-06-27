"""Async subprocess wrappers for ffmpeg/ffprobe."""
import asyncio, json, math, os

class SubprocessError(Exception):
    def __init__(self, cmd, rc, stderr):
        self.cmd=cmd; self.rc=rc; self.stderr=stderr
        super().__init__(f"{cmd} exit {rc}: {stderr[:200]}")

async def run_command(cmd: str, args: list[str], timeout=600) -> tuple[str,str]:
    proc = await asyncio.create_subprocess_exec(cmd,*args,
        stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
    try:
        out,err = await asyncio.wait_for(proc.communicate(), timeout=timeout)
    except asyncio.TimeoutError:
        proc.kill(); await proc.wait()
        raise TimeoutError(f"{cmd} timeout {timeout}s")
    if proc.returncode!=0:
        raise SubprocessError(cmd, proc.returncode or -1, err.decode("utf-8","replace"))
    return out.decode("utf-8","replace"), err.decode("utf-8","replace")

async def get_video_metadata(path: str) -> dict:
    out,_ = await run_command("ffprobe",["-v","error","-print_format","json","-show_format","-show_streams",path])
    data=json.loads(out)
    vs=None
    for s in data.get("streams",[]):
        if s.get("codec_type")=="video": vs=s; break
    vs=vs or {}
    fmt=data.get("format",{})
    return {"duration":float(fmt.get("duration",0)),"width":vs.get("width"),
            "height":vs.get("height"),"frame_rate":vs.get("r_frame_rate"),
            "codec":vs.get("codec_name"),"bit_rate":int(fmt["bit_rate"]) if fmt.get("bit_rate") else None}

async def extract_audio(video: str, out_dir: str) -> str:
    os.makedirs(out_dir,exist_ok=True)
    ap=os.path.join(out_dir,"audio.wav")
    await run_command("ffmpeg",["-y","-i",video,"-vn","-ac","1","-ar","16000","-acodec","pcm_s16le",ap])
    return ap

async def extract_frames(video: str, out_dir: str, duration: float, cfg: dict) -> list[dict]:
    os.makedirs(out_dir,exist_ok=True)
    thr=cfg.get("frame_threshold_sec",5); sm=cfg.get("frame_short_max",5)
    rate=cfg.get("frame_rate_per_sec",1); mx=cfg.get("frame_max_total",30)
    n=sm if duration<thr else min(math.ceil(duration)*rate,mx)
    n=max(1,n)
    pad=0.05; start=duration*pad; end=duration*(1-pad)
    tss=[duration*0.5] if n==1 else [start+(end-start)/(n-1)*i for i in range(n)]
    frames=[]
    for idx,ts in enumerate(tss):
        fp=os.path.join(out_dir,f"frame_{idx+1:02d}.jpg")
        await run_command("ffmpeg",["-y","-ss",str(ts),"-i",video,"-frames:v","1","-q:v","3","-vf","scale='min(1280,iw)':-2",fp])
        frames.append({"index":idx+1,"timestamp":ts,"path":fp})
    return frames