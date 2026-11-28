"""Sentinela — detecção distribuída de voz sintética em chamadas telefônicas."""
import os as _os
import sys as _sys

if _os.name == "nt":
    _os.system("")  # liga as cores ANSI no terminal do Windows (cmd/PowerShell)
for _stream in (_sys.stdout, _sys.stderr):
    try:  # nunca derruba o programa por causa de um caractere que o terminal não sabe mostrar
        _stream.reconfigure(errors="replace")
    except Exception:
        pass
