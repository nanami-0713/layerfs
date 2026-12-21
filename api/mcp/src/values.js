// Values across the MCP boundary, keeping what JSON cannot:
//   bytes    text, or { "base64": "..." } in and out (the Node package's form)
//   integers a whole number outside ±(2^53-1) is { "$layerfs": "int",
//            "value": "<exact decimal>" } in a result, and a decimal string in
//            an argument; a rounded JSON number is never produced or accepted
//   errors   { code, message, detail } in an isError tool result
//
// Argument shapes come from the table entry, not from this file: `readArguments`
// walks the entry's own args and visible options.

import { CHANGE_OPS, PATCH_ACTIONS, globalOptions, NONBLANK_IMAGE, visibleOptions } from "./tools.js";

const WHOLE = /^-?[0-9]+$/;
const BASE64 = /^(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/]{2}==|[A-Za-z0-9+/]{3}=)?$/;
const MAX_I64 = 9223372036854775807n;
const SIZE_PARTS = /^\s*([0-9]+)([KkMmGg]?)\s*$/;
const SIZE_SCALE = { "": 1n, k: 1024n, K: 1024n, m: 1048576n, M: 1048576n, g: 1073741824n, G: 1073741824n };
const CHANGE_OPS_SET = new Set(CHANGE_OPS);
const PATCH_ACTIONS_SET = new Set(PATCH_ACTIONS);
const CHANGE_STRING_FIELDS = new Set(["patch", "path", "from", "to", "old_string", "new_string", "mode"]);
const CHANGE_BOOL_FIELDS = new Set(["overwrite", "replace_all", "recursive"]);
const CHANGE_FIELDS = new Set(["op", "action", "content", ...CHANGE_STRING_FIELDS, ...CHANGE_BOOL_FIELDS]);

/** A tool call whose arguments do not fit the table entry: a protocol error. */
export class InvalidArguments extends Error {
  constructor(message) {
    super(message);
    this.name = "InvalidArguments";
  }
}

const isPlain = (value) => value !== null && typeof value === "object" && !Array.isArray(value);

function refuse(at, why) {
  throw new InvalidArguments(`${at} ${why}`);
}

function whole(at, value) {
  if (typeof value === "number") {
    if (!Number.isSafeInteger(value)) refuse(at, "must be a safe integer; send a decimal string for a larger whole number");
    return value;
  }
  if (typeof value === "string" && WHOLE.test(value)) return BigInt(value);
  refuse(at, "must be a whole number, or a decimal string");
}

function size(at, value) {
  if (typeof value === "number") {
    if (!Number.isSafeInteger(value) || value < 0) refuse(at, "must be a non-negative safe integer, or text such as \"512M\"");
    return value;
  }
  if (typeof value === "string") {
    const match = SIZE_PARTS.exec(value);
    if (match) {
      const digits = BigInt(match[1]);
      const scale = SIZE_SCALE[match[2]];
      if (digits <= MAX_I64 && digits * scale <= MAX_I64) return value;
    }
  }
  refuse(at, "must be a non-negative integer, or a size such as \"512M\" or \"8G\"");
}

function content(at, value) {
  if (typeof value === "string") return value;
  if (isPlain(value) && Object.keys(value).length === 1 && typeof value.base64 === "string") {
    if (!BASE64.test(value.base64)) refuse(at, "has a base64 field that is not base64");
    return Buffer.from(value.base64, "base64");
  }
  refuse(at, "must be text, or { \"base64\": \"...\" } for bytes");
}

function jsonShape(spec, entry, at, value) {
  switch (entry.json_shape) {
    case undefined:
      return value;
    case "string_list":
      if (!Array.isArray(value) || value.some((item) => typeof item !== "string")) {
        refuse(at, "must be an array of strings");
      }
      return value;
    case "string_map":
      if (!isPlain(value) || Object.values(value).some((item) => typeof item !== "string")) {
        refuse(at, "must be an object mapping names to strings");
      }
      return value;
    case "file_changes":
      if (typeof value === "string") return value;
      if (!Array.isArray(value)) refuse(at, "must be unified diff text or an array of change objects");
      for (const [index, item] of value.entries()) {
        const where = `${at}[${index}]`;
        if (!isPlain(item)) refuse(where, "must be a change object");
        for (const key of Object.keys(item)) {
          if (!CHANGE_FIELDS.has(key)) refuse(where, `has unknown change field "${key}"`);
        }
        if (typeof item.op !== "string" || !CHANGE_OPS_SET.has(item.op)) {
          refuse(`${where}.op`, `must be one of ${CHANGE_OPS.join(", ")}`);
        }
        if (item.action !== undefined && (typeof item.action !== "string" || !PATCH_ACTIONS_SET.has(item.action))) {
          refuse(`${where}.action`, `must be one of ${PATCH_ACTIONS.join(", ")}`);
        }
        for (const key of CHANGE_STRING_FIELDS) {
          if (item[key] !== undefined && typeof item[key] !== "string") {
            refuse(`${where}.${key}`, "must be text");
          }
        }
        for (const key of CHANGE_BOOL_FIELDS) {
          if (item[key] !== undefined && typeof item[key] !== "boolean") {
            refuse(`${where}.${key}`, "must be true or false");
          }
        }
        if (item.content !== undefined) {
          content(`${where}.content`, item.content);
        }
      }
      return value;
    case "merge_units":
      if (!Array.isArray(value)) refuse(at, "must be an array of merge units");
      for (const [index, item] of value.entries()) {
        const where = `${at}[${index}]`;
        if (typeof item === "string") continue;
        if (!isPlain(item)) refuse(where, "must be a glob pattern string or { name, patterns }");
        for (const key of Object.keys(item)) {
          if (key !== "name" && key !== "patterns") refuse(where, `has unknown field "${key}"`);
        }
        if (typeof item.name !== "string") refuse(`${where}.name`, "must be text");
        if (!Array.isArray(item.patterns) || item.patterns.some((pattern) => typeof pattern !== "string")) {
          refuse(`${where}.patterns`, "must be an array of strings");
        }
      }
      return value;
    default:
      throw new Error(`${spec.family}.${spec.call}: no reader for json_shape "${entry.json_shape}"`);
  }
}

/** One argument or option as the Node package takes it. */
function convert(spec, entry, at, value) {
  if (entry.kind === "text" && entry.repeat && Array.isArray(value)) {
    if (value.length === 0 || value.some((item) => typeof item !== "string")) {
      refuse(at, "must be text or a nonempty list of text");
    }
    return value;
  }
  switch (entry.kind) {
    case "project":
    case "name":
    case "text":
      if (typeof value !== "string") refuse(at, "must be text");
      if (entry.commit_id && value.length === 0) refuse(at, "must not be empty");
      return value;
    case "int":
      return whole(at, value);
    case "bool":
      if (typeof value !== "boolean") refuse(at, "must be true or false");
      return value;
    case "image":
      if (typeof value !== "string" || !NONBLANK_IMAGE.test(value)) refuse(at, "must be text that is not blank");
      return value;
    case "size":
      return size(at, value);
    case "content":
      return content(at, value);
    case "json":
      return jsonShape(spec, entry, at, value);
    default:
      throw new Error(`${spec.family}.${spec.call}: no reader for kind "${entry.kind}"`);
  }
}

/** The table entry's arguments map, in positional order, and its options. */
function known(spec) {
  const entries = new Map();
  for (const arg of spec.args) entries.set(arg.name, { entry: arg, option: false });
  for (const option of visibleOptions(spec)) entries.set(option.name, { entry: option, option: true });
  return entries;
}

/**
 * `{ positionals, options }` for one call of `spec` from the protocol's
 * `arguments` object. Unknown names, missing required names and values of the
 * wrong kind are `InvalidArguments`; nothing is coerced silently.
 */
export function readArguments(spec, given) {
  const where = `${spec.family}.${spec.call}`;
  if (given === undefined || given === null) given = {};
  if (!isPlain(given)) throw new InvalidArguments(`${where}: arguments must be an object`);

  const entries = known(spec);
  const globals = globalOptions(spec);
  for (const name of Object.keys(given)) {
    if (!entries.has(name) && !(name in globals)) throw new InvalidArguments(`${where}: unknown argument "${name}"`);
  }

  const positionals = [];
  const options = {};
  for (const arg of spec.args) {
    const value = given[arg.name];
    if (value === undefined || value === null) {
      if (!arg.optional) throw new InvalidArguments(`${where}: required argument "${arg.name}" is missing`);
      positionals.push(undefined);
    } else {
      positionals.push(convert(spec, arg, `${where}: argument "${arg.name}"`, value));
    }
  }
  for (const option of visibleOptions(spec)) {
    const value = given[option.name];
    if (value === undefined || value === null) {
      if (option.required) throw new InvalidArguments(`${where}: required option "${option.name}" is missing`);
    } else {
      options[option.name] = convert(spec, option, `${where}: option "${option.name}"`, value);
    }
  }
  if (given.detail !== undefined && given.detail !== null) {
    if (typeof given.detail !== "boolean") refuse(`${where}: option "detail"`, "must be true or false");
    options.detail = given.detail;
  }
  if (globals.with && given.with !== undefined && given.with !== null) {
    if (!Array.isArray(given.with) || given.with.some((name) => typeof name !== "string")) {
      refuse(`${where}: option "with"`, "must be a list of section names");
    }
    const allowed = new Set(globals.with.items.enum);
    const seen = new Set();
    for (const section of given.with) {
      if (!allowed.has(section)) {
        refuse(`${where}: option "with"`, `names unknown section "${section}"; allowed: ${globals.with.items.enum.join(", ")}`);
      }
      if (seen.has(section)) {
        refuse(`${where}: option "with"`, `repeats section "${section}"`);
      }
      seen.add(section);
    }
    options.with = given.with;
  }
  return { positionals, options };
}

/**
 * A result as JSON-safe data: a Buffer becomes `{ base64 }`, and a BigInt that
 * JSON cannot hold exactly becomes `{ "$layerfs": "int", value }`. Recurses.
 */
export function encodeResult(value) {
  if (typeof value === "bigint") return { $layerfs: "int", value: value.toString() };
  if (value instanceof Uint8Array) return { base64: Buffer.from(value).toString("base64") };
  if (Array.isArray(value)) return value.map(encodeResult);
  if (isPlain(value)) {
    const out = {};
    for (const [key, item] of Object.entries(value)) out[key] = encodeResult(item);
    return out;
  }
  return value;
}

/** True for the outcomes whose effects are not known: `Unknown`, `Unresolved`
 * (an earlier `Unknown` on the entity stands), and a refusal whose request
 * was sent with no answer that settled it: `attempted: true`, flat beside the
 * code in either form and in the long form's `detail`. */
export function isUncertain(error) {
  if (error?.code === "Unknown" || error?.code === "Unresolved") return true;
  return error?.attempted === true || error?.detail?.attempted === true;
}
