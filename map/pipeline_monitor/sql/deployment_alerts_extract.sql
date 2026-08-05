CREATE OR REPLACE TABLE
bmlpdp_x_me_emea_d.x_ops_raw_structured.deployment_alerts_output AS
SELECT
    job_id,
    event_time,
    action_name,
    run_by
FROM bmlpdp_x_me_emea_p.x_ops_raw_structured.me_pipeline_deployment_alerts
WHERE LOWER(action_name) = 'reset'
    AND UPPER(run_by) = 'YES';