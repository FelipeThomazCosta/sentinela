"""Propriedades do estado replicado (Entrega 2).  Rodar: python -m unittest -v"""
import itertools
import unittest

from sentinela.pb import sentinela_pb2 as pb
from sentinela.replication import ReplicaStore


def state(call, wins, alerted=False, alert_window=-1, ended=False):
    return pb.CallState(call_id=call, alerted=alerted, alert_window=alert_window, ended=ended,
                        windows=[pb.WindowRecord(window_idx=i, speech=True, p_spoof=p, worker_id=1)
                                 for i, p in wins])


class TestReplicaStore(unittest.TestCase):
    def test_merge_idempotente(self):
        s = ReplicaStore()
        upd = state("c", [(0, 0.9), (1, 0.8)])
        self.assertEqual(s.merge(upd), 2)
        self.assertEqual(s.merge(upd), 0)              # repetir não muda nada
        self.assertEqual(s.summary("c"), (2, False))

    def test_merge_comutativo(self):
        upds = [state("c", [(0, 0.9)]), state("c", [(1, 0.2)]), state("c", [], alerted=True, alert_window=5),
                state("c", [(2, 0.7)])]
        finals = set()
        for perm in itertools.permutations(upds):     # qualquer ordem de chegada
            s = ReplicaStore()
            for u in perm:
                s.merge(u)
            finals.add(s.to_pb("c").SerializeToString(deterministic=True))
        self.assertEqual(len(finals), 1)

    def test_risco_so_usa_janelas_ate_idx(self):
        s = ReplicaStore()
        for i, p in [(0, 0.1), (1, 0.1), (5, 1.0)]:
            s.record("c", i, True, p, 1)
        risk, n = s.risk_at("c", 1, 8)
        self.assertAlmostEqual(risk, 0.1, places=6)    # a janela 5 (futura) não entra
        self.assertEqual(n, 2)

    def test_alerta_so_uma_vez(self):
        s = ReplicaStore()
        self.assertTrue(s.mark_alert("c", 4))
        self.assertFalse(s.mark_alert("c", 9))         # novo líder não repete o ALERTA
        s2 = ReplicaStore()
        s2.merge(s.to_pb("c"))
        self.assertFalse(s2.mark_alert("c", 10))       # nem depois de receber a réplica


if __name__ == "__main__":
    unittest.main()
