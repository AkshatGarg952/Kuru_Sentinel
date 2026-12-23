/**
 * Local-only fault injector for deterministic conformance scenarios.
 * NEVER attached to any live Kuru endpoint.
 */

export function truncateFrame(frame: Uint8Array, bytesToKeep: number): Uint8Array {
  return frame.slice(0, Math.max(0, Math.min(frame.byteLength, bytesToKeep)));
}

export function appendTrailingGarbage(frame: Uint8Array, extraBytes = 3): Uint8Array {
  const out = new Uint8Array(frame.byteLength + extraBytes);
  out.set(frame, 0);
  for (let i = 0; i < extraBytes; i++) out[frame.byteLength + i] = 0xde;
  return out;
}

export function corruptMagic(frame: Uint8Array): Uint8Array {
  const out = frame.slice();
  if (out.byteLength >= 8) {
    out[4] = 0x58; // 'X'
    out[5] = 0x58;
  }
  return out;
}

export function setWireVersion(frame: Uint8Array, version: number): Uint8Array {
  const out = frame.slice();
  if (out.byteLength >= 9) {
    out[8] = version & 0xff; // 4-byte subId + 4-byte magic + version
  }
  return out;
}

export function rewriteSubId(frame: Uint8Array, newSubId: number): Uint8Array {
  const out = frame.slice();
  if (out.byteLength >= 4) {
    const dv = new DataView(out.buffer, out.byteOffset, out.byteLength);
    dv.setUint32(0, newSubId, false);
  }
  return out;
}

export function swapAdjacent<T>(items: readonly T[], index: number): T[] {
  const copy = [...items];
  if (index >= 0 && index + 1 < copy.length) {
    const tmp = copy[index]!;
    copy[index] = copy[index + 1]!;
    copy[index + 1] = tmp;
  }
  return copy;
}

export function dropAtIndex<T>(items: readonly T[], index: number): T[] {
  return items.filter((_, i) => i !== index);
}

export function duplicateAtIndex<T>(items: readonly T[], index: number): T[] {
  if (index < 0 || index >= items.length) return [...items];
  const copy = [...items];
  copy.splice(index + 1, 0, items[index]!);
  return copy;
}
