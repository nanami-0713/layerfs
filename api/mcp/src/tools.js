// One MCP tool per call of the table, generated from the table's argument and
// option kinds (the same kinds api/scripts/node-types.mjs maps). No call,
// argument or result name is written here: the names come from the table.
//
// Kinds:
//   project  "<store>/<project>" text          name, text  text
//   int      a whole number; a decimal string keeps one beyond ±(2^53-1)
//   size     an integer of bytes, or text such as "512M"
//   bool     a boolean
//   image    a sha256: image digest, a Docker image id, or a Docker reference
//   content  text, or bytes as { "base64": "..." }
//   json     any JSON value
//   function on_progress stays in this server (progress goes out as MCP
//            progress notifications).

const WHOLE = /^-?[0-9]+$/;
// Matches Rust's dispatch::guard::arguments::size grammar (optional whitespace, digits, optional K/M/G unit).
export const SIZE = /^\s*[0-9]+[KkMmGg]?\s*$/;
// Rust's str::trim uses Unicode White_Space. Explicit ranges also work
// in JSON Schema validators that compile patterns without Unicode mode.
export const NONBLANK_IMAGE = /[^\u0009-\u000d\u0020\u0085\u00a0\u1680\u2000-\u200a\u2028\u2029\u202f\u205f\u3000]/;

export const CHANGE_OPS = ["write", "edit", "patch", "mkdir", "chmod", "rm", "cp", "mv"];
export const PATCH_ACTIONS = ["modify", "add", "delete"];

const CONTENT_SCHEMA = {
  oneOf: [
    { type: "string" },
    {
      type: "object",
      properties: { base64: { type: "string" } },
      required: ["base64"],
      additionalProperties: false,
    },
  ],
};

const COMMON = {
  project: {
    type: "string",
    description: "a project, as <store>/<project>",
  },
  name: { type: "string" },
  text: { type: "string" },
  int: {
    oneOf: [{ type: "integer" }, { type: "string", pattern: WHOLE.source }],
    description: "a whole number; send a decimal string to keep one beyond ±(2^53-1) exact",
  },
  bool: { type: "boolean" },
  image: {
    type: "string",
    pattern: NONBLANK_IMAGE.source,
    description: "a sha256: image digest, a Docker image id, or a Docker reference such as postgres:17-bookworm",
  },
  size: {
    oneOf: [
      { type: "integer", minimum: 0 },
      { type: "string", pattern: SIZE.source },
    ],
    description: "a size in bytes, or text such as \"512M\" or \"8G\"",
  },
  content: {
    ...CONTENT_SCHEMA,
    description: "text, or bytes as { \"base64\": \"...\" }",
  },
  json: { description: "any JSON value; nested { \"base64\": \"...\" } content is read as bytes by the library" },
};

const JSON_SHAPES = {
  string_list: {
    type: "array",
    items: { type: "string" },
  },
  string_map: {
    type: "object",
    additionalProperties: { type: "string" },
  },
  file_changes: {
    oneOf: [
      { type: "string" },
      {
        type: "array",
        items: {
          type: "object",
          properties: {
            op: { type: "string", enum: CHANGE_OPS },
            action: { type: "string", enum: PATCH_ACTIONS },
            patch: { type: "string" },
            path: { type: "string" },
            from: { type: "string" },
            to: { type: "string" },
            overwrite: { type: "boolean" },
            content: CONTENT_SCHEMA,
            old_string: { type: "string" },
            new_string: { type: "string" },
            replace_all: { type: "boolean" },
            mode: { type: "string" },
            recursive: { type: "boolean" },
          },
          required: ["op"],
          additionalProperties: false,
        },
      },
    ],
  },
  merge_units: {
    type: "array",
    items: {
      oneOf: [
        { type: "string" },
        {
          type: "object",
          properties: {
            name: { type: "string" },
            patterns: { type: "array", items: { type: "string" } },
          },
          required: ["name", "patterns"],
          additionalProperties: false,
        },
      ],
    },
  },
};

/**
 * The global options of a call (call surface 2.0), as schema properties:
 * `detail` for the long form and `with` when the entry lists sections. The
 * server process's `LAYERFS_CALLER` names who makes every call; there is no
 * per-call `caller` property.
 */
export function globalOptions(spec) {
  const out = {
    detail: { type: "boolean", description: "the long form: every key, nulls included" },
  };
  const sections = Object.keys(spec.form?.with ?? {});
  if (sections.length > 0) {
    out.with = {
      type: "array",
      items: { type: "string", enum: sections },
      uniqueItems: true,
      description: `sections to add to the answer: ${sections.join(", ")}`,
    };
  }
  return out;
}

/** The options a client may send: every option that is not a function. */
export function visibleOptions(spec) {
  // functions never cross the protocol
  return spec.options.filter((option) => option.kind !== "function");
}

/** The JSON Schema property of one argument or option. */
export function propertyOf(spec, entry) {
  let base;
  if (entry.kind === "text" && entry.repeat) {
    base = { oneOf: [COMMON.text, { type: "array", minItems: 1, items: COMMON.text }] };
  } else if (entry.kind === "json" && entry.json_shape) {
    base = JSON_SHAPES[entry.json_shape];
    if (!base) throw new Error(`${spec.family}.${spec.call}: no schema for json_shape "${entry.json_shape}"`);
  } else {
    base = COMMON[entry.kind];
    if (!base) throw new Error(`${spec.family}.${spec.call}: no schema for kind "${entry.kind}"`);
  }
  const schema = { ...base };
  if (entry.commit_id && schema.type === "string") {
    schema.minLength = 1;
  }
  const help = typeof entry.help === "string" && entry.help.trim().length > 0 ? entry.help : undefined;
  if (help) schema.description = help;
  return schema;
}

function descriptionOf(spec) {
  const notes = [];
  if (spec.family === "project" && spec.call === "export") {
    notes.push("The destination is a path on the machine running this MCP server, not on the caller; a folder scope refuses this call.");
  }
  if (spec.family === "workspace" && spec.call === "exec") {
    notes.push("Each stream's text is in the result up to its last 1 MiB; a longer stream answers its last 1 MiB, and stdout_file or stderr_file names the file on the machine that holds the whole stream; stdout_bytes and stderr_bytes give its full size. If a background descendant still holds stdout or stderr 200 ms after the root command exits, the pipes close and output_held is true (redirect background output to a file, e.g. > app.log 2>&1 &, so later writes do not hit SIGPIPE/EPIPE).");
  }
  return [spec.help, ...notes].join(" ");
}

/** The MCP tool of one table entry: `{ name, description, inputSchema, spec }`. */
export function toolFor(spec) {
  const properties = {};
  const required = [];
  for (const arg of spec.args) {
    properties[arg.name] = propertyOf(spec, arg);
    if (!arg.optional) required.push(arg.name);
  }
  for (const option of visibleOptions(spec)) {
    properties[option.name] = propertyOf(spec, option);
    if (option.required) required.push(option.name);
  }
  Object.assign(properties, globalOptions(spec));
  return {
    name: `${spec.family}_${spec.call}`,
    description: descriptionOf(spec),
    inputSchema: { type: "object", properties, required, additionalProperties: false },
    // kept off the wire: the server uses it to build the call and its options
    spec,
  };
}

/** The tools of `table`, in the table's order. */
export function toolsOf(table) {
  return table.map(toolFor);
}
