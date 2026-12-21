import { Type, type Field, field, int8, list, map, struct } from "@uwdata/flechette";
import { sameValue } from "./validation";

const bool8 = new Map([
  ["ARROW:extension:name", "arrow.bool8"],
  ["ARROW:extension:metadata", ""],
]);

// Match the native projection once per schema. Required values are still
// validated against the stricter application contract in both directions.
export function nativeField({ name, type }: Field): Field {
  switch (type.typeId) {
    case Type.Bool:
      return field(name, int8(), true, bool8);
    case Type.List:
      return field(name, list(nativeField({ ...type.children[0], name: "l" })));
    case Type.Struct:
      return field(name, struct(type.children.map(nativeField)));
    case Type.Map: {
      const entries = type.children[0].type;
      if (entries.typeId !== Type.Struct) throw Error("Invalid chat map type");
      const [key, value] = entries.children;
      return field(name, map(key, nativeField(value), type.keysSorted));
    }
    default:
      return field(name, type);
  }
}

type Decode = (value: unknown) => unknown;
const mismatch = (): never => {
  throw Error("Arrow schema mismatch");
};

/** Validate physical representations once per schema, then normalize values.
 * Nullability on database exports can be wider than the application contract:
 * required values are checked here and again by the event validator.
 */
export function fieldDecoder(actual: Field, expected: Field): Decode {
  const a = actual.type,
    e = expected.type;
  const extension = actual.metadata?.get("ARROW:extension:name");
  let decode: Decode = (value) => value;
  if (extension) {
    if (
      extension !== "arrow.bool8" ||
      actual.metadata?.get("ARROW:extension:metadata") ||
      a.typeId !== Type.Int ||
      a.bitWidth !== 8 ||
      !a.signed ||
      e.typeId !== Type.Bool
    )
      mismatch();
    // Arrow bool8 defines every nonzero Int8 as true, including negative values.
    decode = (value) => value !== 0;
  } else if (a.typeId === Type.Dictionary) {
    decode = fieldDecoder({ ...actual, type: a.dictionary }, expected);
  } else if (a.typeId === Type.Timestamp && e.typeId === Type.Timestamp) {
    if (a.unit !== e.unit || !a.timezone || !e.timezone) mismatch();
  } else if (a.typeId === Type.List && e.typeId === Type.List) {
    const child = fieldDecoder(a.children[0], e.children[0]);
    decode = (value) => {
      if (!Array.isArray(value)) mismatch();
      return (value as unknown[]).map(child);
    };
  } else if (a.typeId === Type.Struct && e.typeId === Type.Struct) {
    const children = namedDecoders(a.children, e.children);
    decode = (value) => {
      if (!value || typeof value !== "object") mismatch();
      return Object.fromEntries(
        children.map(([name, child]) => [
          name,
          child((value as Record<string, unknown>)[name]),
        ]),
      );
    };
  } else if (a.typeId === Type.Map && e.typeId === Type.Map) {
    const entries = a.children[0],
      target = e.children[0];
    if (
      entries.metadata?.get("ARROW:extension:name") ||
      entries.type.typeId !== Type.Struct ||
      target.type.typeId !== Type.Struct
    )
      return mismatch();
    const targetChildren = target.type.children;
    if (
      entries.nullable ||
      entries.type.children.length !== 2 ||
      entries.type.children[0].nullable
    )
      mismatch();
    const children = entries.type.children.map((f, i) =>
      fieldDecoder(f, targetChildren[i]),
    );
    decode = (value) => {
      if (!Array.isArray(value)) mismatch();
      return (value as unknown[]).map((pair) => {
        if (!Array.isArray(pair) || pair.length !== 2) mismatch();
        return children.map((child, i) => child((pair as unknown[])[i]));
      });
    };
  } else if (!sameValue(a, e)) mismatch();
  return (value) => {
    if (value === null) return expected.nullable ? null : mismatch();
    return decode(value);
  };
}

export function namedDecoders(
  actual: Field[],
  expected: Field[],
): [string, Decode][] {
  if (
    actual.length !== expected.length ||
    new Set(actual.map((f) => f.name)).size !== actual.length
  )
    mismatch();
  const fields = new Map(actual.map((f) => [f.name, f]));
  return expected.map((f) => {
    const source = fields.get(f.name);
    if (!source) return mismatch();
    return [f.name, fieldDecoder(source, f)];
  });
}
