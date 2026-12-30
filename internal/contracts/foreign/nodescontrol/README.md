# nodes-control golden masters (copy)

- Committed copy of nodes-control-goservice's golden masters, module
  `qits.wohlben.eu/nodes-control-golden-masters`, project `nodes`, as of
  release 2026.1230.115505.
- A copy because no repository of the project qits may name a module of another
  project in go.mod (qits-5163).
- nodes-control-goservice verifies this service's published pact in its own
  release (fetch deployed pacts).
- Refresh by hand when this service's calls to it change, from the released
  module:

      rm -rf golden-masters && cp -r "$(go mod download -json qits.wohlben.eu/nodes-control-golden-masters@<version> | jq -r .Dir)/golden-masters" . && chmod -R u+w golden-masters
