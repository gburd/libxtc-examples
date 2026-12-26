# lorb: a limit order book (matching engine) on libxtc

`lorb` is a C port of a C++ limit-order-book / matching engine, built
on libxtc's public primitives.  It is a faithful re-implementation of
the data structures and matching semantics of
Matthew Ding's Limit-Order-Book (C++, on GitHub): price-time
(FIFO) priority, partial fills, and the four order types a real
exchange matching engine handles: Market, Limit, Stop, and Stop-Limit
(each with add / cancel / modify).

The engine is deliberately single-threaded: matching is inherently
sequential (it is the throughput bottleneck of any exchange), so lorb
uses libxtc's map and pool primitives rather than its concurrency
machinery:

  * `xtc_chash` -- the concurrent hash tables for the order map (id ->
    order) and the price->level maps (buy limits, sell limits, stops).
    Reads go through the required `xtc_rcu` read-side bracket.
  * `xtc_slab` -- fixed-size object pools for the `Order` and `Limit`
    nodes, so per-order allocation is a magazine pop, not a `malloc`.
  * `xtc_malloc`/`xtc_free` -- the book struct and the driver's latency
    sample buffer.
  * `xtc_clock_mono` -- per-order latency timing in the driver.

Only the public `xtc_*` API is used (the examples are the consumer
exemplar; no internal `__os_*` / `__xtc_*` symbols).

## Architecture

The classic "How to Build a Fast Limit Order Book" structure, mirrored
one-to-one from the C++ classes as C structs:

```
lob_order   id, buy/sell, shares, limit-price, cat,
            {next,prev} intrusive FIFO links, parent level

lob_limit   one price level: price, size, total_volume, buy/sell,
            {parent,left,right} AVL-tree links,
            {head,tail} FIFO order list

lob_book    buy_tree / sell_tree           (AVL, by price)
            stop_buy_tree / stop_sell_tree  (AVL, by price)
            highest_buy / lowest_sell       (O(1) best bid/offer)
            lowest_stop_buy / highest_stop_sell
            order_map / limit_buy_map / limit_sell_map / stop_map (chash)
            order_slab / limit_slab
```

Each side of the book is a balanced (AVL) tree of price `Limit`s; each
`Limit` holds a doubly-linked FIFO list of `Order`s.  Book-edge
pointers give O(1) best-bid / best-offer.  The maps give O(1) lookup by
order id and by price.  So:

  * Add order      -- O(log M) for the first order at a new price
                      level, O(1) for subsequent orders (M = number of
                      price levels, generally << N orders).
  * Cancel / modify -- O(1) lookup + O(log M) tree fix-up if a level
                      empties.
  * Execute        -- O(1) at the book edge.
  * Best bid/offer -- O(1).

Assumptions (as in the original): shares > 0, prices > 0, order ids
unique.  A `Limit` price of `0` on an `Order` marks a (converted) stop
*market* order.

## Matching rules

These are the engine's contract; `test_lob_diff.c` checks lorb against
an independent reference matcher that implements exactly this list.

  * **Price-time priority.**  An incoming order matches the best
    opposite price first, FIFO within a level, while it crosses (a buy
    at or above the ask, a sell at or below the bid; a market order has
    no bound).  Each fill trades at the resting order's price.  A limit
    remainder rests at the back of its level; a market remainder is
    dropped.
  * **Modify a limit order.**  Same price and no more shares: the size
    is reduced in place and the order keeps its time priority.  Any
    other modify (a new price, or more shares) loses priority: the order
    is pulled and re-entered as a new aggressive order at the new price,
    so it trades against whatever it now crosses and any remainder rests
    at the back of its level.  The book is never left crossed.
  * **Stop election.**  The engine records the last trade price.  After
    every operation that traded, a buy stop is elected when the last
    trade is at or above its stop price, a sell stop when it is at or
    below.  Elected stops fire one at a time -- the lowest elected
    buy-stop level first, then the highest elected sell-stop level, FIFO
    within a level -- and the test is repeated after each, because a
    fired stop's own fills move the last trade price (cascade).  A stop
    market order then trades as a market order; a stop-limit order as a
    limit order at its limit price, resting any remainder.  So stops
    fire on any trade: a market order, a limit order that crosses only
    partly, a modify, or another stop.
  * **Stop on entry.**  A stop whose price is already at or through the
    opposite best quote when it is added (or modified) is elected
    immediately.
  * **Modify a stop / stop-limit.**  Same stop price, same limit price
    and no more shares: changed in place, keeping its place in the
    trigger queue.  Anything else is a cancel plus a re-add under the
    same id (and the stop-on-entry rule applies).

lorb 1.55.0, following the C++ original, did neither of the
trade-driven parts: its modify
re-linked the order at the new price without matching (a modify could
leave best bid above best ask), and it examined stops only after some
operations, against the opposite quote rather than the trade price (a
partly-crossing limit order never fired a stop; an emptied bid side
fired every resting sell stop with no trade).  The differential test
found both; they are fixed.

## Files

  * `lob.h` / `lob.c` -- the engine (order, limit, book merged into one
    translation unit; the C++ three-class split adds nothing in C).
  * `driver.c` -- a self-contained generate-and-process benchmark:
    seeds a resting book, replays a mixed order stream (same order-type
    mix and normal price distribution as the C++ generator), times
    each engine call with `xtc_clock_mono`, and reports throughput plus
    p50/p99/p999 latency, for the stream and for each kind of order.
    Only the engine call is timed: the generator draws its random
    numbers and probes the book for an order to cancel or modify
    before the clock starts.
  * `test_lob.c` -- unit tests ported from the C++ GoogleTest suite:
    add/cancel/modify, BST + AVL structure, market/limit matching with
    partial fills, and each stop / stop-limit order type; plus targeted
    cases for the matching rules above.
  * `test_lob_diff.c` -- differential test: lorb and a flat-array
    reference matcher take the same random stream of limit / market /
    cancel / modify / stop / stop-limit operations (1000 seeds x 2000
    ops by default), and the two books (orders, FIFO positions, level
    totals, book edges) must be identical after every operation.  Its
    prices span a few dozen ticks, so its trees stay a few levels high:
    it checks matching, not balance.  `test_lob.c`'s
    `test_avl_heights_under_churn` is the test of deep trees.
  * `t_assert.h` -- the pass/fail-by-exit-code check macro.

## Build and run

From the repo root, in the nix devShell:

```sh
nix develop --command bash -c 'cd examples/11_lorb && make'
```

(Override `XTC_BUILD` if your libxtc build dir is not `../../build_unix`.)

```sh
make test                       # build + run the unit + differential tests
./lorb                          # 1,000,000 orders, 11,000 resting, seed 12345
./lorb 2000000 11000 42         # n_orders  n_initial  seed
./lorb 1000000 11000 42 5000    # ... price_sd: about 37,000 price levels
```

The fourth argument is the spread of the generated prices in ticks (the
standard deviation around the centre; default 50).  The wider it is, the
more price levels the book has, though not in proportion: a million
orders leave 727 levels at the default and 37,596 at 5000.  The table
below has the counts.

The driver prints the engine's throughput, the book it ended with, and
the latency percentiles of the stream and of each kind of order:

```
processed 1000000 orders: ... s in the engine, ... s with the generator
(... more cancels and modifies found no resting order and were not sent)
throughput: ... orders/s (... M TPS)
book at the end: ... orders on ... bid, ... ask, and ... stop price levels

latency ns            orders    mean     p50     p99    p999        max
all                  1000000     ...     ...     ...     ...        ...
market                   ...     ...     ...     ...     ...        ...
limit add                ...
...
```

Measured 2026-12 on libxtc 2026.12.25, on a 2-socket 112-core x86-64
Linux host, turbo off (1.9 GHz), one pinned core, gcc 14.2 -O2, medians
of 5 runs of 1,000,000 orders each (every run within 2.5% of its median
for orders/s).  The engine is single-threaded by design, so one core is
the whole of it; what it scales with is the book:

| run | book at the end | orders/s | p50 | p99 | p999 |
|---|---|--:|--:|--:|--:|
| `./lorb` (the defaults) | 193k orders, 727 levels | 2.48 M | 312 ns | 742 ns | 1.14 us |
| 1,000 seeded (`./lorb 1000000 1000 7`) | 191k orders, 703 levels | 2.47 M | 312 ns | 734 ns | 1.14 us |
| 100,000 seeded | 264k orders, 746 levels | 2.18 M | 321 ns | 853 ns | 1.60 us |
| 1,000,000 seeded | 1.27 M orders, 823 levels | 2.36 M | 390 ns | 940 ns | 1.68 us |
| `price_sd` 5 | 193k orders, 85 levels | 2.51 M | 307 ns | 732 ns | 1.13 us |
| `price_sd` 500 | 193k orders, 5,795 levels | 2.29 M | 335 ns | 898 ns | 1.33 us |
| `price_sd` 5000 | 194k orders, 37,596 levels | 1.67 M | 386 ns | 1.45 us | 2.16 us |
| `price_sd` 50000 | 194k orders, 90,502 levels | 1.13 M | 654 ns | 1.89 us | 4.31 us |

Each latency includes one read of the clock (`xtc_clock_mono`; a bare
`clock_gettime` takes 29 ns on this host).  By kind of order, on the
default run: an add, a cancel, or a market order is 323-339 ns at the
median, a modify 243-263 ns, and the p999 of every kind is between 0.80
and 1.50 us.  The book grows through a run (the mix adds more than it
removes), so the run's length is part of the workload.

A profile of the default run finds no one hot spot in the engine.  Its
time is spread over the order map's insert and remove (each allocates
or retires a node under a stripe lock), the RCU read bracket, the
per-op `xtc_rcu_synchronize`, and the slab.  With tens of thousands of
price levels the AVL descent and the height loads on the way back up
come first: about a quarter of the engine's samples at 90,000 levels.
The maximum latency of a run that starts from the default seeding
(about 25 ms here) is one operation: the insert that makes the order
map double, which rehashes every entry.  Seeded with a million orders
the map has done its growing before the clock starts, and the maximum
is 0.6 ms.

The figures the driver printed before 2026-12 timed its generator with
the engine (the draws, and up to eight probes of the book for an order
to cancel) and counted probes that found nothing as orders: 1.34 M
orders/s and a 594 ns p50 for the default run on this host, against the
engine's own 2.48 M and 312 ns.

## Design decisions and trade-offs vs the C++ original

**Merged translation unit.**  The C++ splits Order/Limit/Book across
six files with getters/setters and `friend` access.  In C that split
is pure ceremony, so the engine is one `.c`/`.h` pair with the fields
accessed directly.

**Node pools instead of `new`/`delete`.**  Orders and levels come from
two `xtc_slab` pools.  The original heap-allocates every node; the slab
turns the hot per-order allocation into a magazine pop and frees the
whole population in two `xtc_slab_destroy` calls.

**chash for every map.**  The original uses four
`std::unordered_map<int, T*>`.  lorb uses `xtc_chash`, keying on an int
stored inside each node (the map holds a pointer to that field).  Every
`get` is wrapped in the `xtc_rcu` read-side bracket the API requires,
even though the engine is single-threaded -- that is the price of using
the concurrent map, and it is a deliberate demonstration of the API
contract rather than the fastest possible choice for a single thread.
The same contract has a second half that is easy to miss: a node
`xtc_chash_remove` takes out is not freed on the spot but handed to
`xtc_rcu_retire`, and only a writer's `xtc_rcu_synchronize` reclaims it.
A cancelled order and an emptied price level each remove an entry, so an
engine that never calls synchronize grows without bound.  `begin_op`
calls it once per public op, which holds the live allocation count flat;
`test_lob`'s `test_steady_allocation` asserts that.

That call is not free, and the trade is worth seeing.  Measured 2026-12
on a 2-socket 112-core x86-64 Linux host, turbo off, one pinned core
(`./lorb 1000000 11000 7`, gcc -O2), the two builds interleaved A B B A
for 5 rounds, medians of ten (the same build against itself differs by
under 1% in throughput and p50, 1.5% in p99, and 2.6% in p999):

| | without the synchronize | with it |
|---|---|---|
| throughput | 2.88 M orders/s | 2.42 M orders/s (-16%) |
| p50 | 262 ns | 314 ns (+20%) |
| p99 | 809 ns | 878 ns (+7%) |
| p999 | 4208 ns | 1286 ns (-69%) |

So the reclamation costs about 16% of throughput and 20% of the median
op, and buys a p999 three times lower.  The tail is where the retirements
hurt: left unreclaimed they grow the allocator's and the hash buckets'
working set, and the slow op is the one that pays for it.  For an engine
that must bound its worst case rather than maximise its average, that
is the right side of the trade; an engine tuned the other way would
batch the synchronize across several ops instead of calling it on each.

**Correct AVL delete + O(log M) edge recompute (a fix, not a port).**
This is the one place lorb deliberately *diverges* from the original,
because the original is wrong here:

  * The C++ delete rebalances starting from the deleted node's parent,
    which for a deep in-order-successor promotion leaves a lower subtree
    permanently unbalanced.  Over a long mixed stream the tree
    degenerates.  lorb rebalances from the deepest structurally-changed
    node (the successor's original parent) -- the standard AVL-delete
    correction.
  * The C++ patches the best-bid/offer (and stop-edge) pointers with a
    local heuristic on delete that can leave an edge pointer dangling or
    NULL while the tree still holds levels.  lorb instead recomputes the
    four edges from the tree roots (`tree_min`/`tree_max`) in O(log M)
    after any level is removed -- simpler and always correct.
  * lorb's rotations fully re-link parent pointers and the
    grandparent's child slot inside the rotation, so the "child's
    `->parent` disagrees with the parent's child pointer" class of bug
    cannot occur.

These tree changes do not affect matching (the trees are only a price
index).  When the port was written (2026-08) they were validated by an
invariant fuzzer, which is not shipped here: 30 seeds x 2,000,000 mixed
operations each, with
every tree checked for BST order, AVL balance, parent-pointer
consistency, and acyclicity -- all pass.  The stock C++ engine, built
`-O2` and run on its *own* generator, hangs or crashes (use-after-free
in `cancelStopLimit`, then tree degeneration) well before 100,000
orders in the same setup; lorb runs millions of orders per seed
cleanly under AddressSanitizer and UndefinedBehaviorSanitizer.

**Single stop price map = one shared engine limitation, kept.**  Like
the original, all stops (buy and sell, market and limit) live in a
single price-keyed map, so a buy stop and a sell stop cannot coexist at
the same price.  The driver keeps buy stops above the spread and sell
stops below it (the original's convention), which keeps the two sides
in disjoint price ranges so the collision does not arise in practice
(checked: none in 6 seeds x 2,000,000 driver orders); the differential
test simply skips a stop that would land on an opposite-side stop
level.  This is a
faithful limitation, not a lorb bug.

**Cached subtree heights (a second divergence).**  The original's
height query walks the whole subtree, and its rebalance asks for the
heights of both children of every node on the path to the root, so each
price level added or removed costs O(M), not the O(log M) the structure
promises.  With a few hundred levels that hides in the noise; with
thousands it is the whole run.  lorb keeps each node's height on the
node (`lob_limit_t.height`), refreshed by the rotations and by
`balance()` on the way up, so a height is one load.
`test_avl_heights_under_churn` checks every cached height against the
tree after levels have come and gone at random.  Measured 2026-12 on a
2-socket 112-core x86-64 Linux host, turbo off, one pinned core, the
driver's default mix over 11,000 seeded orders, interleaved runs
(medians of 10; the spread of the prices sets the number of levels):

| price levels (bid + ask + stop) | recomputed heights | cached heights |
|---|---|---|
| 716 (`price_sd` 50, 1M orders) | 2.44 M orders/s, p99 0.77 us, p999 3.7 us | 2.47 M orders/s, p99 0.76 us, p999 1.1 us |
| 5,795 (`price_sd` 500, 1M orders) | 1.38 M orders/s, p99 15.4 us, p999 25.1 us | 2.27 M orders/s, p99 0.92 us, p999 1.35 us |
| 17,613 (`price_sd` 5000, 200k orders) | 39.0 k orders/s, p99 129 us, p999 170 us | 1.53 M orders/s, p99 1.43 us, p999 1.88 us |

The same engine on that host, default run (`./lorb`: 1M orders, 727
levels): 2.48 M orders/s in the engine, p50 312 ns, p99 737 ns, p999
1.14 us (the 10 runs of this comparison; the table under "Build and
run" is from 5 others and reads 742 ns for the p99).
