"""Testes unitários das peças que não dependem de rede.  Rodar: python -m unittest -v"""
import time
import unittest

import numpy as np

from sentinela.clocks import STEP_THRESHOLD, LamportClock, PhysicalClock
from sentinela.config import Params
from sentinela.coordinator import CallSession
from sentinela.replication import ReplicaStore


class TestLamport(unittest.TestCase):
    def test_regras(self):
        a, b = LamportClock(), LamportClock()
        self.assertEqual(a.tick(), 1)               # evento local
        enviado = a.tick()                          # envio carimba 2
        b.tick(); b.tick(); b.tick(); b.tick()      # b está em 4
        self.assertEqual(b.update(enviado), 5)      # max(4, 2) + 1
        self.assertEqual(a.update(9), 10)           # max(2, 9) + 1


class TestRelogioFisico(unittest.TestCase):
    def test_offset_e_step(self):
        c = PhysicalClock(offset=10.0)
        self.assertAlmostEqual(c.now() - time.time(), 10.0, delta=0.05)
        self.assertEqual(c.adjust(-10.0), "step")
        self.assertAlmostEqual(c.now() - time.time(), 0.0, delta=0.05)

    def test_slew_nunca_volta_no_tempo(self):
        c = PhysicalClock()
        self.assertEqual(c.adjust(-STEP_THRESHOLD / 2), "slew")
        last = c.now()
        for _ in range(200):
            t = c.now()
            self.assertGreaterEqual(t, last)        # monotônico mesmo corrigindo para trás
            last = t


class TestJanelas(unittest.TestCase):
    def setUp(self):
        self.p = Params()                           # janela 1 s, salto 0,5 s, pedaço 0,2 s, 8 kHz

    def chunk(self, seq):
        return (np.arange(1600, dtype="<i2") + seq).tobytes()

    def test_janelas_de_1s_com_salto_de_meio_segundo(self):
        s = CallSession("c", 8000, self.p, ReplicaStore())
        wins = [w for seq in range(10) for w in s.add_chunk(seq, self.chunk(seq))]   # 2 s de áudio
        self.assertEqual([idx for idx, _, _ in wins], [0, 1, 2])   # [0-1 s], [0,5-1,5 s], [1-2 s]
        self.assertTrue(all(len(pcm) == 8000 * 2 for _, pcm, _ in wins))
        self.assertEqual(wins[0][2], 4)             # janela 0 termina no pedaço 4

    def test_reenvio_duplicado_e_ignorado(self):
        s = CallSession("c", 8000, self.p, ReplicaStore())
        for seq in range(6):
            s.add_chunk(seq, self.chunk(seq))
        self.assertEqual(s.add_chunk(3, self.chunk(3)), [])

    def test_retomada_no_meio_da_chamada(self):
        s = CallSession("c", 8000, self.p, ReplicaStore())          # novo líder recebe a partir do pedaço 30 (6 s)
        wins = [w for seq in range(30, 36) for w in s.add_chunk(seq, self.chunk(seq))]
        self.assertEqual(wins[0][0], 12)            # índice absoluto: 6 s / 0,5 s


if __name__ == "__main__":
    unittest.main()
