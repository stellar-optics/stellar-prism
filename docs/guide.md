# ABI Inspection and Type Generation

Every Soroban contract carries its own interface description. When a contract is built, the Rust SDK embeds a WASM custom section named **`contractspecv0`**: a stream of XDR `ScSpecEntry` values that describe every exported function, user-defined type, error enum and event. `prism` reads that section from deployed bytecode on-chain, so you don't need the contract's source code or a published ABI file.

This guide covers:

1. Resolving and inspecting a contract's interface (`prism abi`, `prism abi inspect`)
2. Pulling and examining the on-chain WASM (`prism wasm dump`, `prism wasm disasm`)
3. Generating event types (`prism generate-types`)

---

## How prism finds a contract's WASM

From a contract ID (`C...`), `prism` makes two RPC calls:

1. `getLedgerEntries` on the contract's **instance** entry (`ContractData` with key `ScvLedgerKeyContractInstance`, durability `persistent`). The instance's `executable` holds the WASM hash.
2. `getLedgerEntries` on the **`ContractCode`** entry for that hash, which returns the raw bytecode.

`prism wasm dump` verifies that the bytecode's SHA-256 equals the hash recorded in the instance and refuses to write the file on a mismatch.

Stellar Asset Contracts (SACs) have no WASM: their executable is `StellarAsset`, built into the protocol. Commands that need an embedded contract spec fail with an error stating that the contract is the Stellar asset contract and has no user-defined ABI.

---

## 1. `prism abi` and `prism abi inspect`

`prism abi <contract-id>` resolves the embedded spec and prints functions, types and events with human-readable argument names. `--function` shows one function, and repeating `--arg` decodes base64 ScVal arguments against that function. `--spec` reads a local `.wasm` or `.json` spec file instead of calling RPC. Parsed specs can be cached with `--spec-cache-dir` and `--spec-cache-ttl`.

```bash
prism abi CCJZ5DGASBWQXR5MPFCJXMBI333XE5U3FSJTNQU7RIKE3P5GN2K2WYD5
```

`prism abi inspect <contract-id>` prints the complete interface as plain Markdown tables (no ANSI colour, even with `--color always`), or as JSON with `--json`.

```bash
prism abi inspect CCJZ5DGASBWQXR5MPFCJXMBI333XE5U3FSJTNQU7RIKE3P5GN2K2WYD5
prism abi inspect CCJZ5DGASBWQXR5MPFCJXMBI333XE5U3FSJTNQU7RIKE3P5GN2K2WYD5 --json
```

### What gets shown

| Spec entry (`ScSpecEntry`) | Shown as |
|---|---|
| `FunctionV0` | Name, signature (`name(arg: type)`), return type, `doc` string |
| `UdtStructV0` | Struct name, fields, field types and docs |
| `UdtUnionV0` | Union name and cases (void or tuple) |
| `UdtEnumV0` | Integer enum name, case names and values |
| `UdtErrorEnumV0` | Error enum name, case names, `u32` codes and docs |
| `EventV0` | Event name, parameters with `topic`/`data` location and docs |

Docstrings come from the `///` comments in the contract's Rust source.

### Markdown output (illustrative)

```markdown
# Contract ABI

## Contract

| Field | Value |
| --- | --- |
| Contract ID | `CCJZ5…WYD5` |
| WASM hash | `7b1f…c09a` |

## Functions

| Name | Signature | Returns | Doc |
| --- | --- | --- | --- |
| `swap` | `swap(to: Address, buy_a: bool, out: i128, in_max: i128) -> i128` | `i128` | Swap tokens; returns the amount paid in. |

## Arguments

| Function | Name | Type | Doc |
| --- | --- | --- | --- |
| `swap` | `to` | `Address` | recipient |
```

### JSON

`prism abi inspect --json` emits a stable object with keys `contractId`, `wasmHash`, `functions`, and optional `structs`, `unions`, `enums`, `errors` and `events`. Each function has `name`, `doc`, `arguments` (`name`, `type`, `doc`) and `returns` (a list of type strings).

```bash
prism abi inspect C... --json | jq '.functions[] | {name, arguments: [.arguments[].type], returns}'
```

`prism abi inspect` has one flag, `--json`; it has no filter flags such as `--functions-only`. Use `prism abi <contract-id> --function <name>` to show one function.

---

## 2. `prism wasm dump <contract_id>`

Saves the verified on-chain bytecode to disk. The destination is required: pass `--output FILE` or `-o FILE`. There is no default filename.

```bash
prism wasm dump C... --output pool.wasm
prism wasm dump C... -o pool.wasm
```

- The file is written only after the SHA-256 check passes.
- On success prism prints the number of bytes written and the SHA-256.

Useful for reproducibility checks: build the contract from source and compare the hashes.

```bash
shasum -a 256 pool.wasm target/wasm32v1-none/release/pool.wasm
```

---

## 3. `prism wasm disasm <contract_id>`

Summarises the module's structure without decompiling it.

```bash
prism wasm disasm C...
```

The output starts with the contract ID, WASM hash, byte size and module version, then prints tables for:

| Section | What it tells you |
|---|---|
| Sections | Section ID, name, contents summary (counts or custom-section name) and byte size |
| Types | Function type signatures |
| Imports | Soroban host functions the contract calls |
| Exports | Exported function names and kinds |
| Tables | Table limits in elements |
| Memories | Initial and maximum memory pages (64 KiB each) |

Custom sections include `contractspecv0`, `contractmetav0` (SDK/rustc version) and `contractenvmetav0` (protocol version). `disasm` is structural: it does not print instruction-level code.

---

## 4. `prism generate-types --contract <contract_id> --out <file>`

Generates Go event structs and unpacking helpers from the contract's WASM event specs. Both `--contract` and `--out` are required; `--out` is a single file path, not a directory.

```bash
prism generate-types --contract C... --out ./events_gen.go
```

The current implementation is a placeholder: it emits a Go file with a sample event struct and an `Unmarshal<Event>` stub rather than parsing the contract's real `contractspecv0` entries. This is tracked in the roadmap below.

---

## 5. Custom error decoding

Contract-specific error name decoding is not implemented in the CLI yet. Failed transactions and simulations show the host error shape (for example `Error(Contract, #2)`), without mapping the `u32` code to an `UdtErrorEnumV0` variant name. See the roadmap.

---

## Roadmap

- Parse the real `contractspecv0` entries in `prism generate-types` and emit complete Go structs and decoders
- Map contract error codes to `UdtErrorEnumV0` names and docstrings in failure output
- TypeScript and other language outputs for contract specs
- Offline `abi inspect` from a local `.wasm` (today `--spec` covers `prism abi`)
