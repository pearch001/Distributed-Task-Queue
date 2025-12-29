import time
from celery import chain, group, chord
from celery_app import celery_app


# Individual tasks for composition
@celery_app.task
def task1(x):
    """First task in the chain"""
    time.sleep(1)
    result = x * 2
    return result


@celery_app.task
def task2(x):
    """Second task in the chain - receives output from task1"""
    time.sleep(1)
    result = x + 10
    return result


@celery_app.task
def task3(x):
    """Third task in the chain - receives output from task2"""
    time.sleep(1)
    result = x ** 2
    return result


@celery_app.task
def multiply_by(x, multiplier):
    """Task for parallel execution"""
    time.sleep(2)
    return x * multiplier


@celery_app.task
def sum_results(numbers):
    """Callback task that sums results from parallel tasks"""
    time.sleep(1)
    total = sum(numbers)
    return {"total": total, "count": len(numbers), "average": total / len(numbers)}


# Task chain example: task1 -> task2 -> task3
def execute_chain(initial_value):
    """
    Execute a chain of tasks sequentially.
    Each task receives the output of the previous task.

    Example: (5 * 2) + 10 = 20, then 20^2 = 400
    """
    task_chain = chain(
        task1.s(initial_value),
        task2.s(),
        task3.s()
    )
    return task_chain.apply_async()


# Task group example: run multiple tasks in parallel
def execute_group(base_number, multipliers):
    """
    Execute multiple tasks in parallel.
    All tasks run simultaneously and return their results as a list.

    Example: multiply 10 by [2, 3, 4, 5] in parallel
    """
    task_group = group(
        multiply_by.s(base_number, m) for m in multipliers
    )
    return task_group.apply_async()


# Chord example: parallel tasks + callback
def execute_chord(base_number, multipliers):
    """
    Execute parallel tasks and then process their results with a callback.
    The callback receives all results from the parallel tasks.

    Example: multiply 10 by [2, 3, 4, 5], then sum all results
    """
    task_chord = chord(
        [multiply_by.s(base_number, m) for m in multipliers]
    )(sum_results.s())
    return task_chord


@celery_app.task
def process_step1(data):
    """Data processing step 1"""
    time.sleep(2)
    return {"step1_result": data.upper(), "processed_at": "step1"}


@celery_app.task
def process_step2(result):
    """Data processing step 2"""
    time.sleep(2)
    step1_data = result["step1_result"]
    return {"step2_result": f"Processed: {step1_data}", "processed_at": "step2"}


@celery_app.task
def process_step3(result):
    """Data processing step 3"""
    time.sleep(2)
    step2_data = result["step2_result"]
    return {"final_result": f"Final: {step2_data}", "processed_at": "step3"}


def execute_data_pipeline(input_data):
    """
    Execute a data processing pipeline chain.
    Each step processes the data and passes it to the next step.
    """
    pipeline = chain(
        process_step1.s(input_data),
        process_step2.s(),
        process_step3.s()
    )
    return pipeline.apply_async()


@celery_app.task
def fetch_user_data(user_id):
    """Fetch user data (parallel task 1)"""
    time.sleep(2)
    return {"user_id": user_id, "name": f"User_{user_id}"}


@celery_app.task
def fetch_order_data(user_id):
    """Fetch order data (parallel task 2)"""
    time.sleep(2)
    return {"user_id": user_id, "orders": [1, 2, 3]}


@celery_app.task
def fetch_preference_data(user_id):
    """Fetch preference data (parallel task 3)"""
    time.sleep(2)
    return {"user_id": user_id, "preferences": {"theme": "dark"}}


@celery_app.task
def aggregate_user_info(results):
    """Aggregate all user information from parallel fetches"""
    user_data, order_data, preference_data = results
    return {
        "user": user_data,
        "orders": order_data,
        "preferences": preference_data,
        "aggregated": True
    }


def execute_user_data_aggregation(user_id):
    """
    Fetch different user data in parallel, then aggregate results.
    This is a common pattern for API aggregation.
    """
    user_chord = chord([
        fetch_user_data.s(user_id),
        fetch_order_data.s(user_id),
        fetch_preference_data.s(user_id)
    ])(aggregate_user_info.s())

    return user_chord


# Complex workflow: chain of chords
@celery_app.task
def validate_data(data):
    """Validation task"""
    time.sleep(1)
    return {"validated": True, "data": data}


@celery_app.task
def transform_data(validated_result):
    """Transform validated data"""
    time.sleep(1)
    return {"transformed": True, "data": validated_result["data"].upper()}


def execute_complex_workflow(data_items):
    """
    Execute a complex workflow combining chains and chords.
    1. Process multiple data items in parallel
    2. Aggregate results
    3. Transform the aggregated data
    """
    # First: validate all items in parallel and sum
    validation_chord = chord(
        [validate_data.s(item) for item in data_items]
    )(sum_results.s())

    # Then: transform the aggregated result
    workflow = chain(validation_chord, transform_data.s())

    return workflow.apply_async()
