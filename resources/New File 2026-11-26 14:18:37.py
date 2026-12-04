resources:
  jobs:
    dev_sdp_customer_pipelines_job:
      name: "[dev] sdp_customer_pipelines_job"
      description: Runs the @dp customer pipeline.
      tasks:
        - task_key: run_sdp_customer_pipeline_dp
          pipeline_task:
            pipeline_id: 66ed9266-75c6-44ad-87a6-69db638d6baa
            full_refresh: false
      queue:
        enabled: true
      parameters:
        - name: env
          default: job
