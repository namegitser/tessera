"""PyTorch comparison models for credit early warning (P08 deep dive §7; blueprint §8.5).

Shown to exercise deep-learning tooling, not to win: on small tabular data the GBM should win or
tie, and the model card says so. Both use BCEWithLogitsLoss with pos_weight = n_neg / n_pos (which
distorts probabilities like class weights do, so their outputs are Platt-calibrated too) and early
stopping on a later, time-based validation slice.

- MLP: features -> 32 -> 16 -> 1 logit, ReLU, dropout 0.2.
- GRU: a borrower's last 8 quarters of features -> GRU(hidden 16) -> linear -> logit; it can see
  trends (three falling EBITDA quarters) the GBM only sees through hand-made _trend features.
"""

from collections import defaultdict
from datetime import date
from typing import Any

import numpy as np
import torch
from torch import nn

SEQ_LEN = 8
torch.set_num_threads(2)  # leave cores to Docker on the laptop


class MLP(nn.Module):
    def __init__(self, n_features: int) -> None:
        super().__init__()
        self.net = nn.Sequential(
            nn.Linear(n_features, 32),
            nn.ReLU(),
            nn.Dropout(0.2),
            nn.Linear(32, 16),
            nn.ReLU(),
            nn.Dropout(0.2),
            nn.Linear(16, 1),
        )

    def forward(self, x: torch.Tensor) -> torch.Tensor:
        out: torch.Tensor = self.net(x).squeeze(-1)
        return out


class BorrowerGRU(nn.Module):
    def __init__(self, n_features: int, hidden: int = 16) -> None:
        super().__init__()
        self.gru = nn.GRU(n_features, hidden, batch_first=True)
        self.head = nn.Linear(hidden, 1)

    def forward(self, x: torch.Tensor) -> torch.Tensor:  # x: (batch, 8 quarters, n_features)
        _, h_n = self.gru(x)  # h_n: (1, batch, hidden)
        out: torch.Tensor = self.head(h_n[-1]).squeeze(-1)
        return out


def sequences(rows: list[dict[str, Any]], x: np.ndarray) -> np.ndarray:
    """Per row, that loan's last SEQ_LEN feature vectors up to and including the row's date,
    left-padded with zeros (oldest first)."""
    by_loan: dict[str, list[tuple[date, int]]] = defaultdict(list)
    for i, r in enumerate(rows):
        by_loan[r["loan_id"]].append((r["as_of_date"], i))
    out = np.zeros((len(rows), SEQ_LEN, x.shape[1]), dtype=np.float32)
    for items in by_loan.values():
        items.sort()
        for pos, (_, i) in enumerate(items):
            window = [j for _, j in items[max(0, pos - SEQ_LEN + 1) : pos + 1]]
            out[i, SEQ_LEN - len(window) :] = x[window]
    return out


def fit(
    model: nn.Module,
    x: np.ndarray,
    y: np.ndarray,
    xv: np.ndarray,
    yv: np.ndarray,
    seed: int,
    epochs: int = 200,
    patience: int = 15,
) -> nn.Module:
    """Adam on full batches; keeps the weights of the best validation loss (early stopping)."""
    torch.manual_seed(seed)
    xt, yt = torch.tensor(np.nan_to_num(x)), torch.tensor(y, dtype=torch.float32)
    xvt, yvt = torch.tensor(np.nan_to_num(xv)), torch.tensor(yv, dtype=torch.float32)
    pos = max(1.0, float(y.sum()))
    loss_fn = nn.BCEWithLogitsLoss(pos_weight=torch.tensor((len(y) - pos) / pos))
    opt = torch.optim.Adam(model.parameters(), lr=0.01)
    best, best_state, waited = float("inf"), None, 0
    for _ in range(epochs):
        model.train()
        opt.zero_grad()
        loss_fn(model(xt), yt).backward()
        opt.step()
        model.eval()
        with torch.no_grad():
            val = float(loss_fn(model(xvt), yvt))
        if val < best - 1e-5:
            best, best_state, waited = val, {k: v.clone() for k, v in model.state_dict().items()}, 0
        elif (waited := waited + 1) >= patience:
            break
    if best_state is not None:
        model.load_state_dict(best_state)
    return model


def predict(model: nn.Module, x: np.ndarray) -> np.ndarray:
    model.eval()
    with torch.no_grad():
        p: np.ndarray = torch.sigmoid(model(torch.tensor(np.nan_to_num(x)))).numpy()
    return p
