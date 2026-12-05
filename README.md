# stream-commit

Retry an async stream **until the first output your user can see or hear**. If a speech provider sends timing metadata and dies, try another. If it has already spoken the first word, surface the failure—don't restart the sentence. A small ESM TypeScript library with no runtime dependencies.

## Install

Install from GitHub with **Bun** or **npm** (choose one):

```sh
bun add github:toma/stream-commit
```

```sh
npm install github:toma/stream-commit
```

Import as `@toma.com/stream-commit`. Built JavaScript and declarations are included. Examples and development use Node 22+.

## Try it with two providers that don't need keys

```js
import { streamWithCommit } from "@toma.com/stream-commit";

const providers = [
  {
    name: "A",
    async *open() {
      yield { timing: 10 };
      throw Error("offline");
    },
  },
  {
    name: "B",
    async *open() {
      yield { timing: 25 };
      yield { audio: [1, 2] };
    },
  },
];
for await (const event of streamWithCommit(providers, {
  commitWhen: (event) => Boolean(event.audio?.length),
}))
  console.log(event);
// { timing: 25 }, then { audio: [1, 2] }. A's timing never escapes.
```

## The contract

1. Supply **factories**, not open connections: `{ name, open(signal): AsyncIterable<T> }`. Only one source is opened at a time, in order.
2. Events are private to that attempt until `commitWhen(event)` returns true. Then the buffered prefix and the committing item are yielded **in their original order**. Without a predicate, even `0`, `false` or `undefined` commits the first event.
3. Opening errors, read errors, empty streams and streams that end without commitment move to the next source. After commitment, a provider error is rethrown unchanged; no backup opens. A throwing application predicate is also rethrown, not retried.
4. If all sources fail, the consumer receives an `AggregateError`. Each entry in `.errors` identifies the source and retains the original failure as `.cause`.

`maxPending` defaults to **64 non-committing events per source**. The next such event abandons that attempt rather than growing memory indefinitely. The limit is in _items_, not bytes: bound individual item sizes in your adapter. Set `maxPending: 0` if the first item must be meaningful.

Pass an `AbortSignal` to cancel the run. `open` receives a per-attempt signal; pass it to your SDK or HTTP request. Breaking out of `for await` aborts that attempt and calls its iterator's `return()` if present. Cancellation cannot force an uncooperative `next()` or cleanup to resolve. The library does not choose a timeout, retry a provider automatically, persist state or roll back external side effects.

## Develop

```sh
npm ci
npm test
npm run demo
```

The demo prints only B's timing and audio. The tests use fake providers and cover cleanup, abort during a read, pre-commit overflow, metadata-only sources, and failure _after_ commitment. No hosted model or API token is involved.

## Provenance and license

The original Toma backup generator dates to January 2025; its explicit first-meaningful-output commitment behavior was added August 2, 2026. This standalone version and tests were assembled in December 2026. MIT; see [LICENSE](./LICENSE).
