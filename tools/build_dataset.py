"""
Gera o dataset do detector baseline e as chamadas de demonstração.

Voz real (bona fide): Free Spoken Digit Dataset (FSDD) — 6 locutores humanos, 8 kHz.
Voz sintética (spoof), três "ataques" com mecanismos diferentes:
  - world : análise/ressíntese com o vocoder WORLD + mudança de pitch
            (imita conversão de voz / clonagem a partir de áudio da vítima)
  - gl    : espectrograma mel -> inversão Griffin-Lim
            (imita pipeline TTS acústico + vocoder Griffin-Lim, ex.: Tacotron 1)
  - tts   : síntese texto-fala do espeak-ng (vozes que nunca existiram)

Tudo passa por um canal telefônico simulado (G.711 mu-law + ruído + ganho), para
que o classificador não aprenda diferenças triviais de gravação.

Separação honesta: locutores/vozes de TESTE nunca aparecem no treino.

Uso:
  git clone --depth 1 https://github.com/Jakobovski/free-spoken-digit-dataset data/fsdd
  python tools/build_dataset.py --fsdd data/fsdd/recordings --out data
Dependências extras (só para gerar dados): pyworld soundfile espeakng-loader
"""
from __future__ import annotations

import argparse
import ctypes
import os
import random
import sys
from collections import defaultdict
from multiprocessing import Pool

import numpy as np
import soundfile as sf
from scipy.signal import istft, resample_poly, stft

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from sentinela.detector import SR, window_features  # noqa: E402

TEST_SPEAKERS = {"theo", "yweweler"}
DIGITS = ["zero", "one", "two", "three", "four", "five", "six", "seven", "eight", "nine"]
TTS_TRAIN_VOICES = ["en-us+m1", "en-us+m2", "en-us+m3", "en-us+f1", "en-us+f2", "en+m4", "en-gb-x-rp+f3", "en-us+klatt"]
TTS_TEST_VOICES = ["en-us+m6", "en-us+f4", "en-gb-scotland+m7", "en-us+klatt3"]
WIN, HOP_W = SR, SR // 2      # janelas de 1 s com salto de 0,5 s (igual ao sistema)


# ---------------------------------------------------------------- ataques
def spoof_world(x: np.ndarray, seed: int) -> np.ndarray:
    import pyworld as pw
    rng = np.random.default_rng(seed)
    x64 = x.astype(np.float64)
    f0, t = pw.dio(x64, SR, frame_period=5.0)
    f0 = pw.stonemask(x64, f0, t, SR)
    sp = pw.cheaptrick(x64, f0, t, SR)
    ap = pw.d4c(x64, f0, t, SR)
    f0 = f0 * rng.uniform(0.85, 1.2)                     # muda o "dono" da voz
    y = pw.synthesize(f0, sp, ap, SR, frame_period=5.0)
    return y[: len(x)].astype(np.float32)


def _mel_fb(n_mels: int = 40, nfft: int = 256) -> np.ndarray:
    hz2mel = lambda f: 2595 * np.log10(1 + f / 700)
    mel2hz = lambda m: 700 * (10 ** (m / 2595) - 1)
    pts = mel2hz(np.linspace(0, hz2mel(SR / 2), n_mels + 2))
    bins = np.floor((nfft + 1) * pts / SR).astype(int)
    fb = np.zeros((n_mels, nfft // 2 + 1))
    for i in range(1, n_mels + 1):
        l, c, r = bins[i - 1], bins[i], bins[i + 1]
        fb[i - 1, l:c] = (np.arange(l, c) - l) / max(c - l, 1)
        fb[i - 1, c:r] = (r - np.arange(c, r)) / max(r - c, 1)
    return fb


_MEL = _mel_fb()
_MEL_PINV = np.linalg.pinv(_MEL)


def spoof_gl(x: np.ndarray, seed: int, iters: int = 32) -> np.ndarray:
    rng = np.random.default_rng(seed)
    _, _, Z = stft(x, SR, nperseg=256, noverlap=192)
    mel = _MEL @ np.abs(Z)                               # "saída do modelo acústico"
    mag = np.maximum(_MEL_PINV @ mel, 0)                 # volta para espectro linear (perde detalhe)
    phase = np.exp(2j * np.pi * rng.random(mag.shape))
    for _ in range(iters):                               # Griffin-Lim: estima a fase
        _, y = istft(mag * phase, SR, nperseg=256, noverlap=192)
        _, _, Z2 = stft(y, SR, nperseg=256, noverlap=192)
        Z2 = Z2[:, : mag.shape[1]]
        if Z2.shape[1] < mag.shape[1]:
            Z2 = np.pad(Z2, ((0, 0), (0, mag.shape[1] - Z2.shape[1])))
        phase = np.exp(1j * np.angle(Z2))
    _, y = istft(mag * phase, SR, nperseg=256, noverlap=192)
    return y[: len(x)].astype(np.float32)


class Espeak:
    def __init__(self):
        import espeakng_loader as el
        self.lib = ctypes.cdll.LoadLibrary(el.get_library_path())
        self.sr = self.lib.espeak_Initialize(0x02, 0, el.get_data_path().encode(), 0)
        self.buf: list[np.ndarray] = []
        CB = ctypes.CFUNCTYPE(ctypes.c_int, ctypes.POINTER(ctypes.c_short), ctypes.c_int, ctypes.c_void_p)

        def _cb(wav, n, _events):
            if n > 0:
                self.buf.append(np.ctypeslib.as_array(wav, shape=(n,)).copy())
            return 0
        self._cb = CB(_cb)
        self.lib.espeak_SetSynthCallback(self._cb)

    def say(self, text: str, voice: str, rate: int, pitch: int) -> np.ndarray:
        self.lib.espeak_SetVoiceByName(voice.encode())
        self.lib.espeak_SetParameter(1, rate, 0)    # espeakRATE (palavras/min)
        self.lib.espeak_SetParameter(3, pitch, 0)   # espeakPITCH (0-100)
        self.buf = []
        b = text.encode()
        self.lib.espeak_Synth(b, len(b) + 1, 0, 0, 0, 0, None, None)
        self.lib.espeak_Synchronize()
        y = np.concatenate(self.buf).astype(np.float32) / 32768.0
        return resample_poly(y, 160, 441).astype(np.float32)   # 22050 -> 8000 Hz


# ---------------------------------------------------------------- canal telefônico
def phone_channel(x: np.ndarray, rng: np.random.Generator) -> np.ndarray:
    x = x / (np.max(np.abs(x)) + 1e-9) * rng.uniform(0.3, 0.9)
    snr_db = rng.uniform(25, 45)
    noise = rng.normal(0, 1, len(x)) * np.sqrt(np.mean(x ** 2) / 10 ** (snr_db / 10))
    x = np.clip(x + noise, -1, 1)
    mu = 255.0                                            # G.711 mu-law (8 bits)
    enc = np.sign(x) * np.log1p(mu * np.abs(x)) / np.log1p(mu)
    enc = np.round(enc * 127) / 127
    return (np.sign(enc) * np.expm1(np.abs(enc) * np.log1p(mu)) / mu).astype(np.float32)


def trim(x: np.ndarray) -> np.ndarray:
    e = np.convolve(x ** 2, np.ones(80) / 80, mode="same")
    idx = np.where(e > e.max() * 1e-3)[0]
    return x[idx[0]: idx[-1] + 1] if len(idx) else x


def build_call(utts: list[np.ndarray], seconds: float, rng: np.random.Generator) -> np.ndarray:
    parts = [np.zeros(int(rng.uniform(0.2, 0.5) * SR), np.float32)]
    total = len(parts[0])
    while total < seconds * SR:
        u = trim(utts[rng.integers(len(utts))])
        u = u / (np.max(np.abs(u)) + 1e-9) * rng.uniform(0.6, 1.0)
        pause = np.zeros(int(rng.uniform(0.12, 0.5) * SR), np.float32)
        parts += [u, pause]
        total += len(u) + len(pause)
    return np.concatenate(parts)[: int(seconds * SR)]


def windows(x: np.ndarray):
    for start in range(0, len(x) - WIN + 1, HOP_W):
        yield x[start: start + WIN]


# ---------------------------------------------------------------- pipeline
def _load(path: str) -> np.ndarray:
    x, sr = sf.read(path, dtype="float32")
    assert sr == SR, path
    return x if x.ndim == 1 else x[:, 0]


def _make_spoofs(args):
    path, seed = args
    x = _load(path)
    return path, spoof_world(x, seed), spoof_gl(x, seed)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--fsdd", default="data/fsdd/recordings")
    ap.add_argument("--out", default="data")
    ap.add_argument("--calls-out", default="calls")
    ap.add_argument("--seed", type=int, default=7)
    a = ap.parse_args()
    rng = np.random.default_rng(a.seed)
    random.seed(a.seed)
    os.makedirs(a.out, exist_ok=True)
    os.makedirs(a.calls_out, exist_ok=True)

    files = sorted(f for f in os.listdir(a.fsdd) if f.endswith(".wav"))
    pools: dict[tuple[str, str], list[np.ndarray]] = defaultdict(list)   # (ataque, fonte) -> enunciados
    print(f"[1/4] {len(files)} gravações humanas; gerando spoofs WORLD e Griffin-Lim...", flush=True)
    jobs = [(os.path.join(a.fsdd, f), i) for i, f in enumerate(files)]
    with Pool(os.cpu_count()) as pool:
        for k, (path, yw, yg) in enumerate(pool.imap(_make_spoofs, jobs, chunksize=20)):
            spk = os.path.basename(path).split("_")[1]
            pools[("bonafide", spk)].append(_load(path))
            pools[("world", spk)].append(yw)
            pools[("gl", spk)].append(yg)
            if k % 500 == 0:
                print(f"   {k}/{len(files)}", flush=True)

    print("[2/4] sintetizando dígitos com espeak-ng...", flush=True)
    tts = Espeak()
    for voice in TTS_TRAIN_VOICES + TTS_TEST_VOICES:
        for d in DIGITS:
            for rate in (130, 160, 190):
                for pitch in (35, 50, 65):
                    pools[("tts", voice)].append(tts.say(d, voice, rate, pitch))

    print("[3/4] montando chamadas e extraindo features por janela...", flush=True)
    calls_per = {"bonafide": 45, "world": 15, "gl": 15, "tts": 12}
    X, y, attack, split, call_ids = [], [], [], [], []
    n_calls = 0
    for (atk, src), utts in sorted(pools.items()):
        is_test = (src in TEST_SPEAKERS) or (src in TTS_TEST_VOICES)
        for _ in range(calls_per[atk]):
            n_calls += 1
            call = phone_channel(build_call(utts, rng.uniform(6, 10), rng), rng)
            for w in windows(call):
                f = window_features(w)
                if f is None:
                    continue
                X.append(f); y.append(0 if atk == "bonafide" else 1)
                attack.append(atk); split.append("test" if is_test else "train")
                call_ids.append(n_calls)
    X = np.asarray(X, np.float32)
    np.savez_compressed(os.path.join(a.out, "features.npz"), X=X, y=np.asarray(y),
                        attack=np.asarray(attack), split=np.asarray(split), call=np.asarray(call_ids))
    att, spl = np.asarray(attack), np.asarray(split)
    for s in ("train", "test"):
        print(f"   {s}: " + ", ".join(f"{k}={int(((att == k) & (spl == s)).sum())}" for k in calls_per))

    print("[4/4] gravando chamadas de demonstração (locutores/vozes de TESTE)...", flush=True)
    demo_rng = np.random.default_rng(a.seed + 1)
    demos = {
        "chamada_legitima_theo.wav": [("bonafide", "theo", 20)],
        "chamada_legitima_yweweler.wav": [("bonafide", "yweweler", 20)],
        "chamada_golpe_clone_theo.wav": [("world", "theo", 20)],
        "chamada_golpe_clone_yweweler.wav": [("gl", "yweweler", 20)],
        "chamada_golpe_tts.wav": [("tts", "en-us+m6", 20)],
        "chamada_mista_theo.wav": [("bonafide", "theo", 10), ("world", "theo", 12)],
    }
    for name, segments in demos.items():
        audio = np.concatenate([build_call(pools[(atk, src)], sec, demo_rng) for atk, src, sec in segments])
        sf.write(os.path.join(a.calls_out, name), phone_channel(audio, demo_rng), SR, subtype="PCM_16")
        print(f"   {name} ({len(audio) / SR:.0f} s)")


if __name__ == "__main__":
    main()
