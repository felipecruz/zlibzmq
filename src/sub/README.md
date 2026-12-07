# sub: subscription matching

Overview: [docs/architecture.md](../../docs/architecture.md).

Three prefix structures, ported from libzmq. A message matches a
subscription when the subscribed prefix is a prefix of the message's first
frame; the empty prefix matches everything.

| File | libzmq | Used by | Stores per prefix |
|---|---|---|---|
| `trie.zig` | `trie_t`, `trie_with_size_t` | SUB/XSUB (default) | a refcount |
| `radix_tree.zig` | `radix_tree_t` | SUB/XSUB with `ZMQ_USE_RADIX_TREE` | a refcount |
| `mtrie.zig` | `generic_mtrie_t<T>` | XPUB, `Mtrie(*Pipe)` | the set of pipes subscribed |

`Trie` and `RadixTree` have the same API: `add` / `rm` (true when the
first reference is added / the last is removed), `check(data)` and
`apply(ctx, f)`, which XSUB uses to resend its subscriptions to a new
pipe. `Mtrie` adds a value to each entry: `rm(prefix, value)` handles an
unsubscription, `rmAll(value, ...)` drops a terminated pipe and reports the
prefixes it held so XPUB can forward the unsubscriptions upstream, and
`match(data, ctx, f)` reports every pipe a message must go to.

## Trie nodes

`trie.zig`'s `Node(Payload)` is shared by `Trie` (payload: refcount) and
`Mtrie` (payload: value set). Children are indexed by byte: none, a single
child, or a table covering `[min, min + count)`. Adding a byte outside the
range widens the table; pruning a child shrinks it back to its live range,
in place and without allocating.

```mermaid
flowchart LR
    root["root<br/>min='b', count=3<br/>table"]
    b["'b'<br/>count=1"]
    d["'d'<br/>refcnt=1"]
    ba["'a'<br/>refcnt=2"]
    da["'a'<br/>refcnt=1"]
    root -- "b" --> b -- "a" --> ba
    root -- "d" --> d -- "a" --> da
```

The trie above holds `"ba"` (subscribed twice), `"d"` and `"da"`. The
root's table slot for `'c'` is null.

## Robustness

- Prefixes come from peers, so depth is attacker-controlled. Nothing
  recurses: `rm` finds the chain to prune on the way down, `rmAll` uses
  libzmq's explicit-stack traversal, and `deinit` frees nodes by pointer
  reversal (the way back up is kept in the child slot being visited).
- Allocation failure returns `error.NoMem` with the structure unchanged.
  `add` frees any nodes it created; `rmAll` sizes its stack and prefix
  buffer in a read-only pass before removing anything. `Trie.rm`,
  `Mtrie.rm` and `RadixTree.rm` never fail (if a radix-tree merge has no
  memory, the nodes stay unmerged, which is still a valid tree).
  `apply` only reads, so failing part-way just stops the callbacks.
- Callbacks are a context plus a comptime function, so they do not
  allocate. They must not modify the structure they are called from.
