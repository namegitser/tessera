"""ONNX Runtime sessions (P09 deep dive §3).

One intra-op thread, sequential execution, all graph optimisations, CPU provider only: with
workers = vCPUs the process never has more runnable compute threads than its CPU quota, which is
what keeps p99 out of CFS throttling.
"""

import numpy as np
import onnxruntime as ort


def make_session(onnx_bytes: bytes) -> ort.InferenceSession:
    so = ort.SessionOptions()
    so.intra_op_num_threads = 1
    so.inter_op_num_threads = 1
    so.execution_mode = ort.ExecutionMode.ORT_SEQUENTIAL
    so.graph_optimization_level = ort.GraphOptimizationLevel.ORT_ENABLE_ALL
    return ort.InferenceSession(onnx_bytes, sess_options=so, providers=["CPUExecutionProvider"])


def run(session: ort.InferenceSession, x: np.ndarray, kind: str) -> np.ndarray:
    """[N, K] probabilities for classifiers; [N, 1] anomaly score s for the forest.

    The forest was trained with missing features as 0 (np.nan_to_num, "no deviation"), so serving
    does the same; the XGBoost classifiers handle NaN natively (learned default directions)."""
    if kind == "anomaly":
        x = np.nan_to_num(x)
    out = session.run(None, {"input": x.astype(np.float32)})
    if kind == "anomaly":
        return -(np.asarray(out[1]).reshape(-1, 1) - 0.5)  # s = -(decision + offset), offset -0.5
    return np.asarray(out[1])
