import { space, ignored, unassigned, prohibited, right, left } from './saslprep-tables.js'
import { check } from '../values.js'

// RFC 4013 stored strings use Unicode 3.2. Reject newer code points before
// normalization and apply the five compatibility mappings corrected since 3.2.
const historical = new Map([
  ['\u{2f868}', '\u{2136a}'],
  ['\u{2f874}', '\u5f33'],
  ['\u{2f91f}', '\u43ab'],
  ['\u{2f95f}', '\u7aae'],
  ['\u{2f9bf}', '\u4d57'],
])
export function preparePassword(input: string) {
  const error = 'Expected a nonempty SASLprep password'
  check(!unassigned.test(input), error)
  const value = input
    .replace(space, ' ')
    .replace(ignored, '')
    .replace(/[\u{2f868}\u{2f874}\u{2f91f}\u{2f95f}\u{2f9bf}]/gu, (c) => historical.get(c)!)
    .normalize('NFKC')
  check(value.length && !prohibited.test(value) && !unassigned.test(value), error)
  if (right.test(value)) {
    const chars = Array.from(value)
    check(!left.test(value) && right.test(chars[0]) && right.test(chars.at(-1)!), error)
  }
  return value
}
