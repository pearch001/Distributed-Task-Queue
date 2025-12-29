import pytest
import time
from unittest.mock import patch, MagicMock
from celery import chain, group, chord
from celery.contrib.testing.worker import start_worker
from celery_app import celery_app

# Import tasks to test
from tasks.basic_tasks import add, send_email, process_data
from tasks.priority_tasks import urgent_task, normal_task, background_cleanup
from tasks.retry_tasks import api_call_with_retry, flaky_operation, critical_task, NetworkError, TimeoutError
from tasks.chained_tasks import (
    task1, task2, task3,
    execute_chain, execute_group, execute_chord,
    multiply_by, sum_results
)


@pytest.fixture(scope='session')
def celery_config():
    """Configure Celery for testing"""
    return {
        'broker_url': 'memory://',
        'result_backend': 'cache+memory://',
        'task_always_eager': True,  # Execute tasks synchronously
        'task_eager_propagates': True,  # Propagate exceptions
    }


@pytest.fixture(scope='session')
def celery_worker_parameters():
    """Configure Celery worker for testing"""
    return {
        'perform_ping_check': False,
    }


class TestBasicTasks:
    """Test suite for basic tasks"""

    def test_add_task(self):
        """Test simple addition task"""
        result = add.apply(args=[5, 10])
        assert result.successful()
        assert result.result == 15

    def test_add_task_with_kwargs(self):
        """Test addition task with keyword arguments"""
        result = add.apply(kwargs={'x': 20, 'y': 30})
        assert result.successful()
        assert result.result == 50

    def test_send_email_task(self):
        """Test email sending task (simulated)"""
        result = send_email.apply(args=[
            'test@example.com',
            'Test Subject',
            'Test Body'
        ])
        assert result.successful()
        assert 'test@example.com' in result.result
        assert 'Test Subject' in result.result

    def test_process_data_task(self):
        """Test data processing task"""
        result = process_data.apply(args=['test_data_123'])
        assert result.successful()
        assert 'test_data_123' in result.result
        assert 'completed' in result.result.lower()


class TestPriorityTasks:
    """Test suite for priority queue tasks"""

    def test_urgent_task(self):
        """Test urgent task execution"""
        result = urgent_task.apply()
        assert result.successful()
        assert 'completed' in result.result.lower()

    def test_normal_task(self):
        """Test normal priority task"""
        result = normal_task.apply()
        assert result.successful()
        assert 'completed' in result.result.lower()

    def test_background_cleanup(self):
        """Test background cleanup task"""
        result = background_cleanup.apply()
        assert result.successful()
        assert 'cleanup completed' in result.result.lower()


class TestRetryBehavior:
    """Test suite for retry logic"""

    @patch('tasks.retry_tasks.random.random')
    def test_api_call_with_retry_success(self, mock_random):
        """Test API call succeeds without retry"""
        # Make random return high value so task succeeds
        mock_random.return_value = 0.7
        result = api_call_with_retry.apply()
        assert result.successful()
        assert result.result == "API call successful"

    @patch('tasks.retry_tasks.random.random')
    def test_api_call_with_retry_failure(self, mock_random):
        """Test API call fails and triggers retry"""
        # Make random always return low value to trigger failures
        mock_random.return_value = 0.3

        # With eager mode, retries are not actually executed
        # We test that the NetworkError is raised
        with pytest.raises(NetworkError):
            result = api_call_with_retry.apply()

    @patch('tasks.retry_tasks.random.random')
    def test_flaky_operation_network_error(self, mock_random):
        """Test flaky operation with network error"""
        # Trigger NetworkError (random < 0.3)
        mock_random.return_value = 0.2

        with pytest.raises(NetworkError):
            flaky_operation.apply()

    @patch('tasks.retry_tasks.random.random')
    def test_flaky_operation_timeout_error(self, mock_random):
        """Test flaky operation with timeout error"""
        # Trigger TimeoutError (0.3 <= random < 0.5)
        mock_random.return_value = 0.4

        with pytest.raises(TimeoutError):
            flaky_operation.apply()

    @patch('tasks.retry_tasks.random.random')
    def test_flaky_operation_value_error_no_retry(self, mock_random):
        """Test flaky operation with ValueError (should not retry)"""
        # Trigger ValueError (0.5 <= random < 0.6)
        mock_random.return_value = 0.55

        with pytest.raises(ValueError):
            flaky_operation.apply()

    @patch('tasks.retry_tasks.random.random')
    def test_flaky_operation_success(self, mock_random):
        """Test flaky operation succeeds"""
        # Success case (random >= 0.6)
        mock_random.return_value = 0.7

        result = flaky_operation.apply()
        assert result.successful()
        assert 'completed successfully' in result.result

    @patch('tasks.retry_tasks.random.random')
    def test_critical_task_retry(self, mock_random):
        """Test critical task with infinite retry"""
        # Always fail to test retry behavior
        mock_random.return_value = 0.5

        with pytest.raises(Exception) as exc_info:
            critical_task.apply()

        assert 'Critical task failed' in str(exc_info.value)


class TestTaskChaining:
    """Test suite for task chains, groups, and chords"""

    def test_task1(self):
        """Test task1 (multiply by 2)"""
        result = task1.apply(args=[5])
        assert result.successful()
        assert result.result == 10

    def test_task2(self):
        """Test task2 (add 10)"""
        result = task2.apply(args=[10])
        assert result.successful()
        assert result.result == 20

    def test_task3(self):
        """Test task3 (square)"""
        result = task3.apply(args=[5])
        assert result.successful()
        assert result.result == 25

    def test_chain_execution(self):
        """Test chain of tasks: task1 -> task2 -> task3"""
        # Chain: (5 * 2) + 10 = 20, then 20^2 = 400
        task_chain = chain(
            task1.s(5),
            task2.s(),
            task3.s()
        )
        result = task_chain.apply()
        assert result.successful()
        assert result.result == 400

    def test_multiply_by_task(self):
        """Test multiply_by task"""
        result = multiply_by.apply(args=[10, 3])
        assert result.successful()
        assert result.result == 30

    def test_sum_results_task(self):
        """Test sum_results callback task"""
        result = sum_results.apply(args=[[10, 20, 30, 40]])
        assert result.successful()
        assert result.result['total'] == 100
        assert result.result['count'] == 4
        assert result.result['average'] == 25

    def test_group_execution(self):
        """Test group of parallel tasks"""
        # Execute multiply_by with different multipliers
        task_group = group(
            multiply_by.s(10, 2),
            multiply_by.s(10, 3),
            multiply_by.s(10, 4)
        )
        result = task_group.apply()
        assert result.successful()
        # Results should be [20, 30, 40]
        results = [r.result for r in result.results]
        assert results == [20, 30, 40]

    def test_chord_execution(self):
        """Test chord (parallel tasks + callback)"""
        # Multiply 5 by [2, 3, 4], then sum results
        task_chord = chord([
            multiply_by.s(5, 2),
            multiply_by.s(5, 3),
            multiply_by.s(5, 4)
        ])(sum_results.s())

        result = task_chord.apply()
        assert result.successful()
        # Results: [10, 15, 20], sum = 45
        assert result.result['total'] == 45
        assert result.result['count'] == 3
        assert result.result['average'] == 15


class TestTaskComposition:
    """Test complex task composition patterns"""

    def test_nested_chain(self):
        """Test nested chains"""
        # Create a chain where each step doubles and adds
        nested = chain(
            task1.s(2),    # 2 * 2 = 4
            task1.s(),     # 4 * 2 = 8
            task2.s(),     # 8 + 10 = 18
        )
        result = nested.apply()
        assert result.successful()
        assert result.result == 18

    def test_chain_with_group(self):
        """Test chain containing a group"""
        # First multiply by 2, then run group of operations
        workflow = chain(
            task1.s(5),  # 5 * 2 = 10
            group(
                multiply_by.s(2),  # 10 * 2 = 20
                multiply_by.s(3),  # 10 * 3 = 30
            )
        )
        result = workflow.apply()
        assert result.successful()
        results = [r.result for r in result.results]
        assert 20 in results
        assert 30 in results


class TestTaskErrors:
    """Test error handling in tasks"""

    def test_task_with_invalid_input(self):
        """Test task behavior with invalid input"""
        with pytest.raises(TypeError):
            add.apply(args=['invalid', 10])

    def test_task_exception_propagation(self):
        """Test that exceptions propagate correctly"""
        # With task_eager_propagates=True, exceptions should propagate
        with pytest.raises(Exception):
            @celery_app.task
            def failing_task():
                raise ValueError("Intentional error")

            failing_task.apply()


class TestTaskResults:
    """Test task result handling"""

    def test_task_result_available(self):
        """Test that task results are available"""
        result = add.apply(args=[100, 200])
        assert result.ready()
        assert result.get() == 300

    def test_task_state(self):
        """Test task state after execution"""
        result = add.apply(args=[1, 1])
        assert result.state == 'SUCCESS'

    def test_task_id_generation(self):
        """Test that each task gets a unique ID"""
        result1 = add.apply(args=[1, 2])
        result2 = add.apply(args=[3, 4])
        assert result1.id != result2.id


class TestTaskConfiguration:
    """Test task configuration and metadata"""

    def test_task_name(self):
        """Test task name is correctly set"""
        assert add.name == 'tasks.basic_tasks.add'

    def test_task_registration(self):
        """Test tasks are registered with Celery app"""
        assert 'tasks.basic_tasks.add' in celery_app.tasks
        assert 'tasks.priority_tasks.urgent_task' in celery_app.tasks

    def test_task_queue_routing(self):
        """Test task queue routing configuration"""
        # Check if routing is configured in celery_app
        routes = celery_app.conf.task_routes
        assert routes is not None


if __name__ == '__main__':
    pytest.main([__file__, '-v'])
