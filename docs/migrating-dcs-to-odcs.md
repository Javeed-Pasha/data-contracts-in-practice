# Migrating from Data Contract Specification (DCS) to ODCS v3

Earlier versions of this POC used the older Data Contract Specification format (`dataContractSpecification: 1.1.0`, with `info:` and `models:` blocks). Data Contract CLI now uses the Open Data Contract Standard (ODCS v3) as its native format, and the CLI can convert old contracts for you. Data Contract CLI still auto-converts DCS files with a warning, but has announced that DCS support will be removed in its next major version (January 2027), so convert now.

The original DCS version of the orders contract is kept here for reference: [`orders.dcs-v1.1.yaml`](orders.dcs-v1.1.yaml).

## Convert

Inside the Spark container (or anywhere `datacontract-cli` is installed):

```bash
docker exec -i spark datacontract export odcs /opt/contracts/old_contract.yaml > contracts/new_contract.yaml
```

Use `docker exec -i` (without `-t`) so terminal colour codes are not written into the YAML file.

## What changes

| DCS 1.1 | ODCS v3 |
| --- | --- |
| `dataContractSpecification: 1.1.0` | `apiVersion: v3.2.0` + `kind: DataContract` |
| `info.title`, `info.version`, `info.owner` | `name`, `version`, `team.name` |
| `servers.<name>.type: dataframe` | list entry with `server: <name>`, `type: custom`, `customType: dataframe` |
| `models.<table>.fields.<column>` | `schema[].properties[]` with `name` |
| `type: double` | `logicalType: number` + `physicalType: double` |
| `minimum: 0` | `logicalTypeOptions.minimum: 0` |
| `enum: [A, B]` | `enum:` list of `- value: A` |

## Verify

```bash
docker exec spark datacontract lint /opt/contracts/new_contract.yaml
```

The pipeline's `promote_silver.py` reads `schema[].properties[].logicalType`, so only ODCS v3 contracts work with it.
