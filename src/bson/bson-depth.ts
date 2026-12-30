export const defaultBSONDepth = 200
export const maximumBSONDepth = 250
// MongoDB reserves extra levels for command envelopes and internal metadata.
export const reservedLevels = 20
// Internal snapshots and journal records can wrap a full command.
export const codecDepth = maximumBSONDepth + reservedLevels
export const depthLimit = Symbol('maxBSONDepth')
export function internalDepth(vars?: object): number {
  return (vars && Reflect.get(vars, depthLimit)) ?? defaultBSONDepth
}
export function storageDepth(vars?: object) {
  return internalDepth(vars) - reservedLevels
}
