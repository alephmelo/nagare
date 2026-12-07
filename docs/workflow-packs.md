# Local Workflow Packs

A Workflow Pack v1 contains a JSON manifest, ordinary Nagare Workflow YAML, and assets. The manifest declares adapter bindings, capabilities, input and output contracts, policy, and secret names. Each Workflow and asset is pinned by its SHA-256 digest.

```sh
nagare packs inspect contracts/v1/fixtures/software-change
nagare packs validate contracts/v1/fixtures/software-change
nagare packs render contracts/v1/fixtures/software-change ./rendered-pack
```

Pass either a directory containing `pack.json` or an explicit JSON manifest file. Paths in `workflows` and `assets` are relative to the manifest directory. Put Workflows together in `dags/` to load them with `nagare --dags ./rendered-pack/dags` after reviewing the export.

Inspection shows the manifest, verified Workflow IDs and digests, and engine compatibility. Bindings remain unresolved declarations and capabilities remain requests. The offline commands read local files and parse Workflow definitions. Activation and adapter configuration are separate operator actions.

`validate` and `render` require a compatible Nagare release. A development build can inspect any valid pack and reports unresolved compatibility until you supply a release to check, for example `nagare packs validate ./my-pack --nagare-version 0.5.0`.

Rendering preserves the verified file bytes and paths in a new destination. It writes `pack.json`, the pinned Workflows and assets, and `pack.lock.json` with the manifest digest, engine version, and file pins. The destination must be absent and its parent must exist. A valid lockfile records a complete render.
