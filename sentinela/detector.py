"""
Detector de voz sintética (baseline do TCC) usado pelos nós de análise.

Pipeline por janela de áudio (1 s, 8 kHz, telefonia):
  1. VAD por energia  -> descarta janelas sem fala (silêncio não é avaliado)
  2. LFCC (Linear Frequency Cepstral Coefficients): 60 filtros lineares, 40 coeficientes,
     + deltas e delta-deltas (120 valores por quadro de 25 ms)
     (feature clássica do baseline ASVspoof para detectar artefatos de vocoder)
  3. Estatísticas da janela (média e desvio de cada coeficiente nos quadros com fala)
  4. Classificador MLP pequeno (pesos em .npz) -> P(sintética)

Só depende de numpy + scipy, para rodar em qualquer máquina do laboratório.
O modelo é plugável: para usar o modelo do TCC basta outra classe com o mesmo
método `score(pcm, sr) -> (p_spoof, has_speech)`.
"""
from __future__ import annotations

import numpy as np
from scipy.fft import dct

SR = 8000            # taxa de amostragem de telefonia
FRAME = 200          # 25 ms
HOP = 80             # 10 ms
NFFT = 512           # resolução de ~15,6 Hz por bin
N_FILTERS = 60
N_CEPS = 40


def _linear_filterbank(n_filters: int = N_FILTERS, nfft: int = NFFT, sr: int = SR) -> np.ndarray:
    """Banco de filtros triangulares espaçados LINEARMENTE (o 'L' do LFCC).
    Diferente do MFCC (escala mel), mantém resolução nas altas frequências,
    onde vocoders costumam deixar artefatos."""
    edges = np.linspace(0, sr / 2, n_filters + 2)
    bins = np.floor((nfft + 1) * edges / sr).astype(int)
    fb = np.zeros((n_filters, nfft // 2 + 1))
    for i in range(1, n_filters + 1):
        left, center, right = bins[i - 1], bins[i], bins[i + 1]
        for k in range(left, center):
            fb[i - 1, k] = (k - left) / max(center - left, 1)
        for k in range(center, right):
            fb[i - 1, k] = (right - k) / max(right - center, 1)
    return fb


_FB = _linear_filterbank()
_WIN = np.hamming(FRAME)


def frame_signal(x: np.ndarray) -> np.ndarray:
    if len(x) < FRAME:
        x = np.pad(x, (0, FRAME - len(x)))
    n = 1 + (len(x) - FRAME) // HOP
    idx = np.arange(FRAME)[None, :] + HOP * np.arange(n)[:, None]
    return x[idx]


def _deltas(feat: np.ndarray, width: int = 2) -> np.ndarray:
    """Derivada temporal por regressão (padrão HTK)."""
    padded = np.pad(feat, ((width, width), (0, 0)), mode="edge")
    num = sum(k * (padded[width + k: len(feat) + width + k] - padded[width - k: len(feat) + width - k])
              for k in range(1, width + 1))
    return num / (2 * sum(k * k for k in range(1, width + 1)))


def lfcc(x: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    """Retorna (features [n_quadros, 120], energia_db [n_quadros])."""
    x = np.append(x[0], x[1:] - 0.97 * x[:-1])                 # pré-ênfase
    frames = frame_signal(x)
    energy_db = 10 * np.log10(np.mean(frames ** 2, axis=1) + 1e-10)
    spec = np.abs(np.fft.rfft(frames * _WIN, NFFT)) ** 2       # espectro de potência
    fbank = np.log(spec @ _FB.T + 1e-10)                       # log energia por filtro linear
    ceps = dct(fbank, type=2, axis=1, norm="ortho")[:, :N_CEPS]
    d1 = _deltas(ceps)
    d2 = _deltas(d1)
    return np.hstack([ceps, d1, d2]), energy_db


def speech_mask(energy_db: np.ndarray) -> np.ndarray:
    """VAD simples: quadro é fala se está a menos de 30 dB do pico e acima de um piso absoluto."""
    return (energy_db > energy_db.max() - 30) & (energy_db > -55)


def window_features(x: np.ndarray, min_speech_ratio: float = 0.25) -> np.ndarray | None:
    """Vetor de 240 dimensões (média + desvio) ou None se a janela não tem fala suficiente."""
    feats, edb = lfcc(x.astype(np.float64))
    mask = speech_mask(edb)
    if mask.mean() < min_speech_ratio or mask.sum() < 10:
        return None
    sel = feats[mask]
    return np.concatenate([sel.mean(axis=0), sel.std(axis=0)])


def pcm16_to_float(pcm: bytes) -> np.ndarray:
    return np.frombuffer(pcm, dtype="<i2").astype(np.float32) / 32768.0


class Detector:
    """MLP de 1 camada oculta carregado de um .npz gerado por tools/train_detector.py."""

    def __init__(self, model_path: str):
        m = np.load(model_path)
        self.mean, self.std = m["mean"], m["std"]
        self.W1, self.b1, self.W2, self.b2 = m["W1"], m["b1"], m["W2"], m["b2"]
        self.threshold = float(m["threshold"])

    def predict_features(self, f: np.ndarray) -> float:
        z = (f - self.mean) / self.std
        h = np.maximum(0.0, z @ self.W1 + self.b1)             # ReLU
        logit = float(h @ self.W2 + self.b2)
        return 1.0 / (1.0 + np.exp(-logit))                    # P(sintética)

    def score(self, x: np.ndarray, sr: int = SR) -> tuple[float, bool]:
        if sr != SR:
            raise ValueError(f"esperado {SR} Hz, recebido {sr} Hz")
        f = window_features(x)
        if f is None:
            return 0.0, False
        return self.predict_features(f), True
