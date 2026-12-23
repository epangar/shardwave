"""Causal self-attention with a KV cache, shared by the models."""

import torch
import torch.nn.functional as F
from torch import Tensor

# The keys and values of one layer, each [batch, heads, tokens, head size].
KV = tuple[Tensor, Tensor]


def attend(q: Tensor, k: Tensor, v: Tensor, past: KV | None) -> tuple[Tensor, KV]:
    """Attends from q to the cached tokens followed by the new ones.

    Returns the output as [batch, tokens, hidden] and the extended cache.
    """
    cached = 0
    if past is not None:
        cached = past[0].shape[2]
        k, v = torch.cat((past[0], k), dim=2), torch.cat((past[1], v), dim=2)
    kv = (k, v)

    # Grouped-query attention: several query heads share one key/value head.
    if (groups := q.shape[1] // k.shape[1]) > 1:
        k, v = k.repeat_interleave(groups, dim=1), v.repeat_interleave(groups, dim=1)

    # New token i sees every cached token and the new ones up to itself. For a
    # single new token that is everything, so it needs no mask.
    new = q.shape[2]
    mask = None
    if new > 1:
        mask = torch.ones(new, cached + new, dtype=torch.bool, device=q.device).tril(cached)
    out = F.scaled_dot_product_attention(q, k, v, attn_mask=mask)
    return out.transpose(1, 2).flatten(2), kv
