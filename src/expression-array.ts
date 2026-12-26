// Expression arrays retain missing cells for positional operations until BSON output.
export class ExpressionArray extends Array<any> {}

// An empty multikey array can contribute a BSON undefined index key.
// Keep that tag distinct from an explicit null in command replies.
export class DistinctArray extends Array<any> {}
