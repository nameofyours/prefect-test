from prefect import flow, task, get_run_logger
from prefect.variables import Variable

@task
def process_data(item_id, should_fail=False):
    logger = get_run_logger()

    multiplier = Variable.get("pipeline_multiplier", default=10)

    if should_fail:
        logger.error(f"Simulated crash on item {item_id}")
        raise ValueError(f"Database timeout on item {item_id}")
        
    logger.info(f"Successfully processed item {item_id}")
    return item_id * multiplier


@flow(name="Subflow: Strict Pipeline")
def strict_subflow():
    logger = get_run_logger()
    logger.info("Starting strict subflow")

    futures = []
    for i in [1, 2, 3]:
        futures.append(process_data.submit(item_id=i, should_fail=(i == 2)))
    
    results = [f.result(raise_on_failure=True) for f in futures]
    return results


@flow(name="Subflow: Resilient Pipeline")
def resilient_subflow():
    logger = get_run_logger()
    logger.info("Starting resilient subflow")
    
    futures = []
    for i in [4, 5, 6]:
        futures.append(process_data.submit(item_id=i, should_fail=(i == 5)))
    
    results = []
    for f in futures:
        result = f.result(raise_on_failure=False)
        
        if isinstance(result, Exception):
            logger.warning(f"Task failed. Error: {result}")
        else:
            results.append(result)
            
    return results


@flow(name="Main Orchestrator")
def main_orchestrator():
    logger = get_run_logger()
    logger.info("Starting the main pipeline...")
    
    res_results = resilient_subflow()
    logger.info(f"Resilient subflow yielded: {res_results}")
    
    try:
        strict_subflow()
    except Exception as e:
        logger.error(f"Strict subflow crashed: {e}")

if __name__ == "__main__":
    main_orchestrator()
