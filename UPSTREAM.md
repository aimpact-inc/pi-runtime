# Source history

This is an independent repository. Its starting point was [Ancienttwo/pi-rust at f04ef0ec](https://github.com/Ancienttwo/pi-rust/tree/f04ef0eca3353630a8be786058455a58041c9be6), based on [bigfish1913/pi-rust v1.4.0](https://github.com/bigfish1913/pi-rust/releases/tag/v1.4.0). The [Apache-2.0 license](LICENSE) covers new contributions. See the [MIT permission notice](LICENSES/MIT.txt), [original notice](LICENSES/NOTICE-upstream.txt) and [attribution](NOTICE) for the imported material.

The initial import keeps the provider and agent source trees (consolidated into `src/ai/` and `src/agent/` in the single-crate `pi-runtime` package) and their tests. The host profile also reuses the JSONL transport, event projection and external tool validator. The upstream terminal UI, plugin loader, shell, updater, account store, release workflows and application history are outside this workspace.

## Updating a component

Compare a pinned release to the previous source revision. Review the change in the owning module and its callers before applying a targeted patch. Keep the existing copyright notices. Record the upstream revision, included paths and local differences in the pull request.

Keep dependencies within [the existing license allowlist](deny.toml). Changes must support commercial use and closed-source distribution. For excluded dependencies use a permitted implementation or implement the public behavior independently. Verify the locked graph, all retained tests and the host contract before advancing the source revision. Never merge an upstream release branch wholesale.

### Structured tool results

The first selective update takes only the six files under `crates/rpi-agent/` changed by [bigfish1913/pi-rust#732](https://github.com/bigfish1913/pi-rust/commit/a9b37b2f2db101ebd4af238d98e216aa61419dad). It carries structured results through the agent hooks and accounts for their memory usage. No upstream CLI, plugin or distribution changes are included. The RPC adapter retains the structured object alongside the explicit model-facing content.

The local Rust type stores structured output in an `Arc` so that each tool event can share the same value. The RPC field remains `structuredContent`. Omitting the field and recording an explicit JSON null remain distinct in the agent codec. RPC tool replies require an object when the field is present.

Set `REFERENCE` to the absolute path of an upstream checkout. Compare the original import by patch ID, then inspect local adaptations separately.

```sh
revision=a9b37b2f2db101ebd4af238d98e216aa61419dad
import=f30bc474704b4c4938e2dbb4fd3820579a1b5099
source_id=$(git -C "$REFERENCE" diff "$revision^" "$revision" -- crates/rpi-agent/ | git patch-id --stable | cut -d' ' -f1)
import_id=$(git diff "$import^" "$import" -- crates/rpi-agent/ | git patch-id --stable | cut -d' ' -f1)
test -n "$source_id" && test "$source_id" = "$import_id" || exit 1
git diff "$import" HEAD -- crates/rpi-agent/
```

## Provider contracts

The provider catalogue and adapters were implemented in this repository. Endpoint choices and routing behavior were checked against vendor documentation, [Magpie v0.1.7041](https://github.com/yetone/magpie/blob/v0.1.7041/internal/provider/presets.go) and the [CC Switch 4.0.60 HTTP routes](https://github.com/farion1231/cc-switch/blob/v4.0.60/src-tauri/src/proxy/server.rs). Neither application is bundled or linked. Each proxy retains ownership of its upstream accounts. See [provider verification](docs/provider-verification.md) for the scope of the tests.
