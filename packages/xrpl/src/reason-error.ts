/**
 * Base class for xrpl boundary errors that carry a stable machine-readable reason alongside the
 * human message. `new.target.name` preserves each subclass's runtime `name`, which depends on class
 * names surviving to runtime. That holds here (plain tsc output, no minifier).
 */
export abstract class XrplReasonError<R extends string> extends Error {
    constructor(
        readonly reason: R,
        message: string,
    ) {
        super(message);
        this.name = new.target.name;
    }
}
