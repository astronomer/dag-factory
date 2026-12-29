# Defaults

DAG Factory allows you to define default values for DAG-level arguments and Airflow
[default_args](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/dags.html#default-arguments). There are several ways to accomplish this:

- Define the `default_args` within each DAG definition in the DAGs YAML file;
- Declare a `default` block within the toplevel of the DAGs YAML file;
- Define the `default_args_config_dict` argument when instantiating the `DAGFactory` class;
- Create one or multiple `defaults.yml` or `defaults.yaml` and declare the `defaults_config_path` argument in the `DAGFactory` class. This approach includes support for combining multiple `defaults.yml` or `defaults.yaml` files.

Although you cannot use the last two configurations together, you can use a combination of the first two configurations with either the third or the last.

Below, we detail how to use each of these approaches and also how to combine them.

## Specifying `default_args` directly in the DAG YAML specification

This configuration affects only the DAG where the `default_args` are defined.

You can override or define specific `default_args` at the individual DAG level. This strategy allows you to customize arguments for each DAG without affecting others. Not only can existing `default_args` be overridden directly in a DAG configuration, but also other DAG-level arguments can be added.

```yaml
etl:
   default_args:
      start_date: '2024-12-31'
      retries: 1  # A new default_arg was added
...
```

## YAML top-level `default`

This configuration affects all the DAGs defined in the YAML file where the `default` block is declared.

The `default` top-level block enables you to share standard settings and configurations across all DAGs in your YAML configuration, with the arguments automatically applied to each DAG defined in the file.
It is one of DAG Factory's most powerful features; using defaults allows for the dynamic generation of multiple DAGs.

### Benefits of using the `default` block

- Consistency: Ensures uniform configurations across all tasks and DAGs.
- Maintainability: Reduces duplication by centralizing common properties.
- Simplicity: Makes configurations easier to read and manage.
- Dynamic Generation: Use a single default block to generate more than a single DAG easily.

### Example usage of the `default` block

#### Specifying `default_args` in the `default` block

Using a `default` block in a YAML file allows for those key-value pairs to apply to each DAG defined in that same file. One of the most common examples is using a `default` block to specify `default_args` for each DAG defined in that file. Every DAG defined in the file inherits these arguments. Below is an example of this.

   ```yaml title="Usage of default block for default_args in YAML"
   --8<-- "dev/dags/airflow2/example_dag_factory_default_args.yml"
   ```

#### Example using of default block for dynamic DAG generation

 Not only can the `default` block in a YAML file be used to define `default_args` for one or more DAGs, you can also use it to create the skeleton of "templated" DAGs. In the example below, the `default` block defines both the `default_args` of a DAG, and also default Tasks. These Tasks provide a "template" for the DAGs defined in this file. Each DAG (`machine_learning`, `data_science`, `artificial_intelligence`) is defined using the values from the `default` block, and, like with `default_args`, can override these values. **This is a powerful way to use DAG Factory to dynamically create DAGs using a single configuration.**

 ```yaml title="Usage of default block in YAML"
   --8<-- "dev/dags/airflow2/example_dag_factory_default_config.yml"
 ```

 When both the `default` block and a DAG define `tasks`, they are merged by `task_id`. A task that appears in both is merged key by key, and the DAG's values win. Tasks that only appear in the `default` block are kept, and tasks that only appear in the DAG are added. In the example above, each DAG's `load` task sets its own `bash_command` and inherits `operator` and `dependencies` from the default `load` task, so every DAG runs `extract`, `transform` and `load`. `task_groups` are merged the same way by `group_name`. This works whether `tasks` and `task_groups` are written as lists or as mappings.

 Two exceptions apply to `tasks`:

- If a DAG task sets an `operator` or `decorator` that differs from the default task with the same `task_id`, it replaces the default task instead of merging with it.
- If a DAG sets `tasks` to an empty value (`tasks:`, `tasks: []` or `tasks: {}`), the DAG has no tasks and does not inherit the default ones.

 Other list values, such as `tags`, are not merged: a list in the DAG replaces the list in the `default` block.

## Specifying `default` arguments via a Python dictionary

This configuration affects DAGs created using the `DagFactory` class with the `default_args_config_dict` argument.

It allows you to define DAG-level arguments, including the `default_args`, using Python dictionaries.

### Example of using a Python-defined default configuration

```yaml title="Usage of default block in YAML"
--8<-- "dev/dags/airflow2/example_dag_factory_default_config.yml"
```

 In this example, users create a YAML DAG by using the `DagFactory` class and declare default arguments in the form of a Python dictionary by setting the `default_args_config_dict` parameter in the `DAGFactory` class. This feature mirrors the functionality of
 manually specifying a `defaults_config_path` in the `DAGFactory` class, described in the next section.

```python title="Usage of default_args_config_dict in .py file"
--8<-- "dev/dags/example_dag_factory_default_config_dict.py:13:19"
```

## Declaring default values using the `defaults.yml` or `defaults.yaml` file

This configuration affects DAGs created using the `DagFactory` class without the `default_args_config_dict` argument.

If a `defaults.yml` file is present in the same directory as the YAML file representing the DAG, DagFactory will use it to build the DAG.

If the `defaults.yml` is added to a separate directory, users can share it using `DagFactory`'s argument `defaults_config_path`.

### Example of declaring the `default_args` using `defaults.yml`

 Starting DAG Factory 0.22.0, you can also keep the `default_args` in the `defaults.yml` file. The configuration
 from `defaults.yml` will be applied to all DAG Factory-generated DAGs. **Be careful, DagFactory will apply these to all
 generated DAGs.**

 ```yaml title="defaults.yml"
   --8<-- "dev/dags/defaults.yml"
 ```

### Example usage of DAG-level configurations in `defaults.yml`

   In Airflow, not all DAG-level arguments are supported under `default_args`, because they are DAG-specific and not
   used by any operator classes, such as `schedule` and `catchup`. To set default values for those arguments, they need
   to be added at the root level of `defaults.yml` as follows:

   ```yaml
   schedule: 0 1 * * *   # set DAG-specific arguments at the root level
   catchup: False

   default_args:
      start_date: '2024-12-31'
  ...
   ```

### Combining multiple `defaults.yml` files

It is possible to combine and merge the content of multiple `defaults.yml` files.

To accomplish this, you should declare in the `defaults_config_path` a folder that is a parent folder of a DAG-defined `YAML` file. In this case, DAG Factory will merge all the `defaults.yml` configurations, following the directories' hierarchy, and give precedence to the arguments declared in the `defaults.yml` file closest to the DAG YAML file.

As an example, let's say there are DagFactory DAGs defined inside the `a/b/c/some_dags.yml` file following this directory tree:

```shell
sample_project
└── a
    ├── b
    │   ├── c
    │   │   ├── defaults.yml
    │   │   └── some_dags.yml
    │   └── defaults.yml
    └── defaults.yml
```

Assuming you instantiate the DAG by using:

```python
load_yaml_dags(
   "a/b/c/some_dags.yml",
   defaults_config_path="a"
)`

The DAG will be using the default configuration defined in all the following files:

- `a/b/c/some_dags.yml`
- `a/b/c/defaults.yml`
- `a/b/defaults.yml`
- `a/defaults.yml`

Following this precedence order. Illustrating, if the DAG `owner` is declared both in `a/b/c/defaults.yml` and in `a/defaults.yml`, the one that takes precedence is the `a/b/c/defaults.yml`, since it is closer to the DAG YAML file.

## Timezone

DAG Factory uses an optional **`timezone`** string when turning YAML date values into timezone-aware datetimes. If you omit it, **`UTC`** is used. Use any name supported by [Pendulum](https://pendulum.eustace.io/docs/#timezone) (for example `UTC`, `America/New_York`, `Europe/Berlin`).

Timezone applies in **two separate places**; they are not interchangeable:

1. **DAG-level `timezone`** (top-level on each DAG, or inherited from the YAML `default:` block via merging) — used when parsing the DAG’s own **`start_date`** and **`end_date`** fields.
2. **`default_args.timezone`** — used only when parsing **`start_date`** and **`end_date`** inside **`default_args`**.

```yaml title="DAG-level and default_args timezone"
default:
  timezone: UTC
  default_args:
    start_date: "2024-01-01"
    timezone: America/New_York   # applies only to default_args.start_date / end_date

my_dag:
  timezone: Europe/London        # applies to this DAG's start_date / end_date (if set)
  schedule: "0 3 * * *"
  tasks:
    - task_id: t1
      operator: airflow.operators.bash.BashOperator
      bash_command: "echo hello"
```

Relative values such as `2 days` are anchored to the **start of the current calendar day** in the chosen timezone, then shifted backward by the parsed delta (see `dagfactory.utils.get_datetime`). The special string `"now"` resolves to the current instant in the chosen timezone (`UTC` when omitted).

Dates without an offset (for example `2026-01-01` or `2026-01-01 09:00`) are interpreted as wall-clock time in the chosen timezone. Dates that already carry an explicit offset (for example `2026-01-01T00:00:00+08:00` or `2026-01-01T00:00:00Z`) preserve the instant they describe: they keep their original offset when `timezone` is omitted, or convert to `timezone` when one is specified.

Note two important details:

- **Inline offsets are fixed (no DST):** a numeric offset such as `+08:00` or `-05:00` represents a fixed UTC offset and does not observe daylight saving time. If you need DST-aware scheduling, set an IANA `timezone` name (such as `America/New_York`).
- **DAG-level `timezone` does not apply to `default_args.start_date` or `default_args.end_date`:** set `default_args.timezone` (or include an explicit offset on the date itself) to control the timezone of dates inside `default_args`.

!!! warning "Behavior change"
    Earlier versions dropped the offset on tz-aware `start_date`/`end_date` values and relabeled the wall-clock time with `timezone` (`UTC` when omitted). For example, `2026-01-01T00:00:00+08:00` with no `timezone` previously resolved to `2026-01-01T00:00:00+00:00` (00:00 UTC) and now resolves to `2025-12-31T16:00:00+00:00` (16:00 UTC). The same applies to the `Z` suffix when combined with a non-UTC `timezone`. Existing DAGs with offset-bearing dates may see their first logical date shift on upgrade, which can trigger an additional backfill run when `catchup` is enabled.

A dedicated example lives in the test fixtures: `tests/fixtures_without_default_yaml/dag_factory_timezone.yml` (DAG-level `timezone` vs `default_args.timezone`). The shared canonical fixture `tests/fixtures/dag_factory.yml` sets `timezone: UTC` on `example_dag`.

!!! note
    DAG-level `timezone` is a **DAG Factory** configuration key used during YAML loading. It is **not** passed to Airflow’s `DAG()` constructor; only the resulting aware datetimes are. If you put `timezone` under `default_args`, that key remains in the `default_args` mapping passed to Airflow along with other defaults—ensure your Airflow version tolerates it for your operators, or keep `timezone` only at DAG / `default` level if you only need it for DAG-level dates.

### Cron schedule and timezone

A plain cron string in **`schedule`** follows Airflow’s scheduler rules for your Airflow version. To set the **timetable’s** timezone explicitly, model the schedule as a **`CronTriggerTimetable`** (see [Custom Python objects](custom_py_object.md#3-airflow-timetable)). For other schedule types, see [Schedule](schedule.md).

## Combining multiple methods of defining default values

Given the various ways to specify top-level DAG arguments, including `default_args`, the following precedence order is applied if multiple places define the same argument:

1. In the DAG configuration
2. In the `default` block within the workflow's YAML file
3. The arguments defined in `default_args_config_dict`
4. If (3) is not declared, the `defaults.yml` hierarchy.

!!! note
    The `defaults.yml` is preferred over `defaults.yaml`.
