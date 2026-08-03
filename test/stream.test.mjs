import test from "node:test";
import assert from "node:assert/strict";
import { streamWithCommit } from "@toma.com/stream-commit";
const collect = async (it) => {
  const out = [];
  for await (const x of it) out.push(x);
  return out;
};
const src = (name, open) => ({ name, open });
const values = (...xs) =>
  async function* () {
    yield* xs;
  };
const bad = Error("broken transport");

test("metadata from a failed provider never escapes, successful prefix is replayed exactly once", async () => {
  const sources = [
    src("a", async function* () {
      yield "meta:a";
      throw bad;
    }),
    src("b", values("meta:b", "audio", "more")),
  ];
  assert.deepEqual(
    await collect(
      streamWithCommit(sources, { commitWhen: (x) => x === "audio" }),
    ),
    ["meta:b", "audio", "more"],
  );
});
test("default commits on the first item, including falsey values", async () => {
  assert.deepEqual(
    await collect(streamWithCommit([src("a", values(0, false, undefined))])),
    [0, false, undefined],
  );
});
test("failure after commitment is surfaced as-is and no backup opens", async () => {
  let tried = false;
  const it = streamWithCommit([
    src("a", async function* () {
      yield 1;
      throw bad;
    }),
    src("b", () => {
      tried = true;
      return values(2)();
    }),
  ]);
  assert.equal((await it.next()).value, 1);
  await assert.rejects(it.next(), (err) => err === bad);
  assert.equal(tried, false);
});
test("empty and metadata-only sources yield nothing, then fall through", async () => {
  assert.deepEqual(
    await collect(
      streamWithCommit(
        [src("a", values()), src("b", values(0)), src("c", values(1))],
        { commitWhen: Boolean },
      ),
    ),
    [1],
  );
});
test("exhaustion exposes each named failure in order with its cause", async () => {
  await assert.rejects(
    collect(
      streamWithCommit([
        src("empty", values()),
        src("factory", () => {
          throw bad;
        }),
      ]),
    ),
    (e) =>
      e instanceof AggregateError &&
      e.errors[0].message.includes("empty") &&
      e.errors[1].cause === bad,
  );
  await assert.rejects(
    collect(streamWithCommit([])),
    (e) => e instanceof AggregateError && e.errors.length === 0,
  );
});
test("bounded pre-commit buffering closes a noisy source before trying another", async () => {
  let closed = false;
  const it = streamWithCommit(
    [
      src("noise", async function* () {
        try {
          while (true) yield 0;
        } finally {
          closed = true;
        }
      }),
      src("b", values(1)),
    ],
    { commitWhen: Boolean, maxPending: 1 },
  );
  assert.deepEqual(await collect(it), [1]);
  assert.ok(closed);
});
test("zero buffer allows meaningful output immediately; invalid limits are rejected", async () => {
  assert.deepEqual(
    await collect(streamWithCommit([src("a", values(3))], { maxPending: 0 })),
    [3],
  );
  for (const maxPending of [-1, 0.5, Infinity])
    await assert.rejects(
      collect(streamWithCommit([], { maxPending })),
      RangeError,
    );
});
test("a broken application predicate is not disguised as provider failure", async () => {
  let second = false;
  const it = streamWithCommit(
    [
      src("a", values(1)),
      src("b", () => {
        second = true;
        return values(2)();
      }),
    ],
    {
      commitWhen: () => {
        throw bad;
      },
    },
  );
  await assert.rejects(collect(it), (e) => e === bad);
  assert.equal(second, false);
});
test("breaking consumption calls iterator.return and signals the adapter", async () => {
  let cleaned = false,
    wasAborted = false;
  for await (const x of streamWithCommit([
    src("a", async function* (s) {
      try {
        yield 1;
        yield 2;
      } finally {
        cleaned = true;
        wasAborted = s.aborted;
      }
    }),
  ])) {
    assert.equal(x, 1);
    break;
  }
  assert.ok(cleaned && wasAborted);
});
test("abort before consumption opens nothing", async () => {
  let tried = false;
  const c = new AbortController();
  c.abort(bad);
  await assert.rejects(
    collect(
      streamWithCommit(
        [
          src("a", () => {
            tried = true;
            return values(1)();
          }),
        ],
        { signal: c.signal },
      ),
    ),
    (err) => err === bad,
  );
  assert.equal(tried, false);
});
test("in-flight cancellation reaches the provider and never triggers failover", async () => {
  const c = new AbortController();
  let opened;
  const ready = new Promise((r) => {
    opened = r;
  });
  let second = false;
  const run = collect(
    streamWithCommit(
      [
        src("a", async function* (s) {
          opened();
          await new Promise((_, reject) =>
            s.addEventListener("abort", () => reject(s.reason), { once: true }),
          );
        }),
        src("b", () => {
          second = true;
          return values(1)();
        }),
      ],
      { signal: c.signal },
    ),
  );
  await ready;
  c.abort(bad);
  await assert.rejects(run, (e) => e === bad);
  assert.equal(second, false);
});
