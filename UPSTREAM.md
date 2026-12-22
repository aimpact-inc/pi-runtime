# Source history

This is an independent repository. Its starting point was [Ancienttwo/pi-rust at f04ef0ec](https://github.com/Ancienttwo/pi-rust/tree/f04ef0eca3353630a8be786058455a58041c9be6), based on [bigfish1913/pi-rust v1.4.0](https://github.com/bigfish1913/pi-rust/releases/tag/v1.4.0). The [Apache-2.0 license](LICENSE) covers new contributions. See the [MIT permission notice](LICENSES/MIT.txt), [original notice](LICENSES/NOTICE-upstream.txt) and [attribution](NOTICE) for the imported material.

The initial import keeps the provider and agent source trees and their tests. The host profile also reuses the JSONL transport, event projection and external tool validator. The upstream terminal UI, plugin loader, shell, updater, account store, release workflows and application history are outside this workspace.

## Updating a component

Compare a pinned release to the previous source revision. Review the change in the owning module and its callers before applying a targeted patch. Keep the existing copyright notices. Record the upstream revision, included paths and local differences in the pull request.

Keep dependencies within [the existing license allowlist](deny.toml). Changes must support commercial use and closed-source distribution. For excluded dependencies use a permitted implementation or implement the public behavior independently. Verify the locked graph, all retained tests and the host contract before advancing the source revision. Never merge an upstream release branch wholesale.
