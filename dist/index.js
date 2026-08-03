/** Try streams in order. Once output is visible, no other source may replay it. */
export async function* streamWithCommit(sources, { commitWhen = () => true, maxPending = 64, signal } = {}) {
    if (!Number.isSafeInteger(maxPending) || maxPending < 0)
        throw new RangeError("maxPending must be a nonnegative safe integer");
    signal?.throwIfAborted();
    const failures = [];
    for (const source of sources) {
        const controller = new AbortController();
        const cancel = () => controller.abort(signal?.reason);
        signal?.addEventListener("abort", cancel, { once: true });
        let iterator;
        let done = false;
        let committed = false;
        let predicateError = false;
        try {
            signal?.throwIfAborted();
            iterator = source.open(controller.signal)[Symbol.asyncIterator]();
            const pending = [];
            while (true) {
                signal?.throwIfAborted();
                const event = await iterator.next();
                signal?.throwIfAborted();
                if (event.done) {
                    done = true;
                    if (!committed)
                        throw new Error("Stream ended before committing output");
                    return;
                }
                if (!committed) {
                    let meaningful;
                    try {
                        meaningful = commitWhen(event.value);
                    }
                    catch (error) {
                        predicateError = true;
                        throw error;
                    }
                    if (!meaningful) {
                        if (pending.length >= maxPending)
                            throw new RangeError("Pre-commit event limit exceeded");
                        pending.push(event.value);
                        continue;
                    }
                    committed = true;
                    for (const previous of pending) {
                        signal?.throwIfAborted();
                        yield previous;
                    }
                    pending.length = 0;
                }
                signal?.throwIfAborted();
                yield event.value;
            }
        }
        catch (cause) {
            signal?.throwIfAborted();
            if (committed || predicateError)
                throw cause;
            failures.push(new Error(`Source ${source.name} failed before commitment`, { cause }));
        }
        finally {
            signal?.removeEventListener("abort", cancel);
            controller.abort();
            if (!done && iterator?.return) {
                try {
                    await iterator.return();
                }
                catch {
                    /* Cleanup must not mask the provider failure. */
                }
            }
        }
    }
    throw new AggregateError(failures, "No source produced committed output");
}
