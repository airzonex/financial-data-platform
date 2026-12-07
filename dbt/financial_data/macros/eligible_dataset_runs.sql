{% macro eligible_dataset_runs(dataset_name) %}

    {% set pipeline_run_id = var('pipeline_run_id') %}

    {% if pipeline_run_id is not integer or pipeline_run_id <= 0 %}
        {{ exceptions.raise_compiler_error(
            "pipeline_run_id must be a positive integer"
        ) }}
    {% endif %}

    {% if dataset_name not in ['rgbi', 'keyrate'] %}
        {{ exceptions.raise_compiler_error(
            "Unsupported dataset: " ~ dataset_name
        ) }}
    {% endif %}

    select d.id
    from {{ source('metadata', 'dataset_runs') }} as d
    join {{ source('metadata', 'pipeline_runs') }} as p
      on p.id = d.pipeline_run_id
    join {{ source('metadata', 'pipeline_steps') }} as s
      on p.id = s.pipeline_run_id
     and s.step_name = 'staging_' || d.dataset
     and s.step_type = 'staging'
    where p.pipeline_name = 'financial_data'
      and d.dataset = '{{ dataset_name }}'
      and s.status = 'success'
      and (
            (
                p.status = 'success'
                and d.status = 'success'
            )
            or
            (
                p.id = {{ pipeline_run_id }}
                and p.status = 'running'
                and d.status = 'running'
            )
      )

{% endmacro %}