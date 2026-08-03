export interface StreamSource<T> {
    name: string;
    open: (signal: AbortSignal) => AsyncIterable<T>;
}
export interface CommitOptions<T> {
    /** Defaults to the first item. Before committing, events stay private to this attempt. */
    commitWhen?: (event: T) => boolean;
    /** Maximum number of non-committing events retained per provider. Defaults to 64. */
    maxPending?: number;
    signal?: AbortSignal;
}
/** Try streams in order. Once output is visible, no other source may replay it. */
export declare function streamWithCommit<T>(sources: Iterable<StreamSource<T>>, { commitWhen, maxPending, signal }?: CommitOptions<T>): AsyncGenerator<T>;
