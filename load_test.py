#!/usr/bin/env python3
"""
Load Testing Script for Distributed Task Queue

This script performs comprehensive load testing by:
- Submitting 1000 tasks across different priority queues
- Measuring execution time and throughput
- Generating detailed performance reports
- Testing worker auto-scaling behavior
- Analyzing queue distribution and task completion rates

Usage:
    python load_test.py [--tasks 1000] [--workers 4] [--report]
"""

import time
import asyncio
import argparse
import statistics
from datetime import datetime, timedelta
from typing import List, Dict, Tuple
from concurrent.futures import ThreadPoolExecutor, as_completed
import json
import sys

# Import Celery app and tasks
from celery_app import celery_app
from tasks.basic_tasks import add, send_email, process_data
from tasks.priority_tasks import urgent_task, normal_task, background_cleanup
from tasks.retry_tasks import api_call_with_retry

# For API testing
import requests

# Import monitoring
from monitoring.metrics import metrics, get_metrics_summary


class LoadTester:
    """Load testing framework for distributed task queue"""

    def __init__(self, num_tasks: int = 1000, num_workers: int = 4):
        self.num_tasks = num_tasks
        self.num_workers = num_workers
        self.results = {
            'submitted': [],
            'completed': [],
            'failed': [],
            'execution_times': [],
            'queue_distribution': {
                'high_priority': 0,
                'default': 0,
                'low_priority': 0
            }
        }
        self.start_time = None
        self.end_time = None

    def generate_task_distribution(self) -> List[Tuple[str, str, dict]]:
        """
        Generate task distribution across priorities.
        - 20% high priority (urgent tasks)
        - 50% default priority (normal tasks)
        - 30% low priority (background tasks)
        """
        tasks = []

        # High priority tasks (20%)
        high_count = int(self.num_tasks * 0.2)
        for i in range(high_count):
            tasks.append((
                'tasks.priority_tasks.urgent_task',
                'high_priority',
                {}
            ))

        # Default priority tasks (50%)
        default_count = int(self.num_tasks * 0.5)
        for i in range(default_count):
            if i % 2 == 0:
                tasks.append((
                    'tasks.basic_tasks.add',
                    'default',
                    {'x': i, 'y': i + 1}
                ))
            else:
                tasks.append((
                    'tasks.basic_tasks.process_data',
                    'default',
                    {'data_id': f'data_{i}'}
                ))

        # Low priority tasks (30%)
        low_count = self.num_tasks - high_count - default_count
        for i in range(low_count):
            tasks.append((
                'tasks.priority_tasks.background_cleanup',
                'low_priority',
                {}
            ))

        return tasks

    def submit_task_via_celery(self, task_name: str, queue: str, params: dict) -> Dict:
        """Submit a task directly via Celery"""
        try:
            task = celery_app.tasks.get(task_name)
            if not task:
                return {'error': f'Task {task_name} not found'}

            start = time.time()
            result = task.apply_async(kwargs=params, queue=queue)
            submit_time = time.time() - start

            return {
                'task_id': result.id,
                'task_name': task_name,
                'queue': queue,
                'submit_time': submit_time,
                'status': 'submitted'
            }
        except Exception as e:
            return {'error': str(e), 'task_name': task_name}

    def submit_task_via_api(self, task_name: str, queue: str, params: dict) -> Dict:
        """Submit a task via FastAPI endpoint"""
        try:
            start = time.time()
            response = requests.post(
                'http://localhost:8000/tasks/submit',
                json={
                    'task_name': task_name,
                    'params': params,
                    'queue': queue
                },
                timeout=5
            )
            submit_time = time.time() - start

            if response.status_code == 200:
                data = response.json()
                data['submit_time'] = submit_time
                return data
            else:
                return {'error': response.text, 'task_name': task_name}
        except Exception as e:
            return {'error': str(e), 'task_name': task_name}

    def submit_tasks_batch(self, tasks: List[Tuple], method: str = 'celery') -> List[Dict]:
        """Submit tasks in batch using ThreadPoolExecutor"""
        print(f"\n📤 Submitting {len(tasks)} tasks using {method}...")

        results = []
        submit_func = self.submit_task_via_celery if method == 'celery' else self.submit_task_via_api

        with ThreadPoolExecutor(max_workers=20) as executor:
            future_to_task = {
                executor.submit(submit_func, task[0], task[1], task[2]): task
                for task in tasks
            }

            for future in as_completed(future_to_task):
                result = future.result()
                results.append(result)

                if 'error' not in result:
                    self.results['submitted'].append(result)
                    self.results['queue_distribution'][result.get('queue', 'default')] += 1
                else:
                    self.results['failed'].append(result)

                # Progress indicator
                if len(results) % 100 == 0:
                    print(f"  Submitted: {len(results)}/{len(tasks)}")

        return results

    def wait_for_completion(self, task_ids: List[str], timeout: int = 600) -> Dict:
        """Wait for all tasks to complete with timeout"""
        print(f"\n⏳ Waiting for task completion (timeout: {timeout}s)...")

        start = time.time()
        completed = 0
        failed = 0

        while time.time() - start < timeout:
            still_pending = []

            for task_id in task_ids:
                result = celery_app.AsyncResult(task_id)

                if result.ready():
                    execution_time = time.time() - start

                    if result.successful():
                        completed += 1
                        self.results['completed'].append({
                            'task_id': task_id,
                            'result': result.result,
                            'execution_time': execution_time
                        })
                        self.results['execution_times'].append(execution_time)
                    else:
                        failed += 1
                        self.results['failed'].append({
                            'task_id': task_id,
                            'error': str(result.info)
                        })
                else:
                    still_pending.append(task_id)

            # Update progress
            total = completed + failed
            if total % 50 == 0 and total > 0:
                print(f"  Progress: {total}/{len(task_ids)} tasks completed")

            if not still_pending:
                break

            task_ids = still_pending
            time.sleep(1)

        return {
            'completed': completed,
            'failed': failed,
            'pending': len(task_ids),
            'total_time': time.time() - start
        }

    def check_worker_stats(self) -> Dict:
        """Check worker statistics"""
        try:
            inspect = celery_app.control.inspect()

            stats = inspect.stats()
            active = inspect.active()
            registered = inspect.registered()

            worker_count = len(stats) if stats else 0
            active_tasks = sum(len(tasks) for tasks in active.values()) if active else 0

            return {
                'worker_count': worker_count,
                'active_tasks': active_tasks,
                'stats': stats,
                'registered_tasks': len(registered.get(list(registered.keys())[0], [])) if registered else 0
            }
        except Exception as e:
            return {'error': str(e)}

    def check_queue_lengths(self) -> Dict:
        """Check current queue lengths"""
        try:
            from monitoring.metrics import redis_client

            return {
                'high_priority': redis_client.llen('high_priority'),
                'default': redis_client.llen('default'),
                'low_priority': redis_client.llen('low_priority')
            }
        except Exception as e:
            return {'error': str(e)}

    def run_load_test(self, method: str = 'celery') -> Dict:
        """Run complete load test"""
        print("\n" + "=" * 70)
        print("🚀 DISTRIBUTED TASK QUEUE LOAD TEST")
        print("=" * 70)
        print(f"Tasks to submit: {self.num_tasks}")
        print(f"Submission method: {method}")
        print(f"Target workers: {self.num_workers}")
        print(f"Start time: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")

        # Check initial worker state
        print("\n📊 Initial Worker State:")
        initial_stats = self.check_worker_stats()
        print(f"  Active workers: {initial_stats.get('worker_count', 0)}")
        print(f"  Active tasks: {initial_stats.get('active_tasks', 0)}")

        # Check initial queue state
        print("\n📦 Initial Queue State:")
        initial_queues = self.check_queue_lengths()
        for queue, length in initial_queues.items():
            if queue != 'error':
                print(f"  {queue}: {length}")

        # Generate task distribution
        tasks = self.generate_task_distribution()
        print(f"\n📋 Task Distribution:")
        print(f"  High priority: {int(self.num_tasks * 0.2)}")
        print(f"  Default priority: {int(self.num_tasks * 0.5)}")
        print(f"  Low priority: {self.num_tasks - int(self.num_tasks * 0.2) - int(self.num_tasks * 0.5)}")

        # Start load test
        self.start_time = time.time()

        # Submit tasks
        submitted = self.submit_tasks_batch(tasks, method=method)
        submission_time = time.time() - self.start_time

        successful_submissions = [s for s in submitted if 'error' not in s]
        task_ids = [s['task_id'] for s in successful_submissions]

        print(f"\n✅ Submission complete:")
        print(f"  Successful: {len(successful_submissions)}")
        print(f"  Failed: {len(submitted) - len(successful_submissions)}")
        print(f"  Submission time: {submission_time:.2f}s")
        print(f"  Submission rate: {len(successful_submissions) / submission_time:.2f} tasks/sec")

        # Monitor queue lengths during execution
        print("\n📊 Queue lengths after submission:")
        post_submit_queues = self.check_queue_lengths()
        for queue, length in post_submit_queues.items():
            if queue != 'error':
                print(f"  {queue}: {length}")

        # Wait for completion
        completion_stats = self.wait_for_completion(task_ids, timeout=600)

        self.end_time = time.time()
        total_time = self.end_time - self.start_time

        # Final worker stats
        print("\n📊 Final Worker State:")
        final_stats = self.check_worker_stats()
        print(f"  Active workers: {final_stats.get('worker_count', 0)}")
        print(f"  Active tasks: {final_stats.get('active_tasks', 0)}")

        # Generate report
        report = self.generate_report(
            submission_time=submission_time,
            total_time=total_time,
            completion_stats=completion_stats,
            initial_stats=initial_stats,
            final_stats=final_stats
        )

        return report

    def generate_report(self, submission_time: float, total_time: float,
                       completion_stats: Dict, initial_stats: Dict,
                       final_stats: Dict) -> Dict:
        """Generate comprehensive performance report"""

        completed = len(self.results['completed'])
        failed = len(self.results['failed'])
        total_submitted = len(self.results['submitted'])

        # Calculate statistics
        if self.results['execution_times']:
            avg_execution = statistics.mean(self.results['execution_times'])
            median_execution = statistics.median(self.results['execution_times'])
            min_execution = min(self.results['execution_times'])
            max_execution = max(self.results['execution_times'])
            std_execution = statistics.stdev(self.results['execution_times']) if len(self.results['execution_times']) > 1 else 0
        else:
            avg_execution = median_execution = min_execution = max_execution = std_execution = 0

        # Calculate throughput
        throughput = completed / total_time if total_time > 0 else 0
        submission_rate = total_submitted / submission_time if submission_time > 0 else 0

        # Success rate
        success_rate = (completed / total_submitted * 100) if total_submitted > 0 else 0

        report = {
            'test_info': {
                'total_tasks': self.num_tasks,
                'target_workers': self.num_workers,
                'start_time': datetime.fromtimestamp(self.start_time).isoformat(),
                'end_time': datetime.fromtimestamp(self.end_time).isoformat(),
                'duration': total_time
            },
            'submission': {
                'submitted': total_submitted,
                'submission_time': submission_time,
                'submission_rate': submission_rate
            },
            'execution': {
                'completed': completed,
                'failed': failed,
                'pending': completion_stats.get('pending', 0),
                'success_rate': success_rate,
                'total_execution_time': total_time
            },
            'performance': {
                'throughput': throughput,
                'avg_execution_time': avg_execution,
                'median_execution_time': median_execution,
                'min_execution_time': min_execution,
                'max_execution_time': max_execution,
                'std_execution_time': std_execution
            },
            'queue_distribution': self.results['queue_distribution'],
            'workers': {
                'initial_count': initial_stats.get('worker_count', 0),
                'final_count': final_stats.get('worker_count', 0),
                'initial_active_tasks': initial_stats.get('active_tasks', 0),
                'final_active_tasks': final_stats.get('active_tasks', 0)
            }
        }

        return report

    def print_report(self, report: Dict):
        """Print formatted performance report"""
        print("\n" + "=" * 70)
        print("📈 LOAD TEST PERFORMANCE REPORT")
        print("=" * 70)

        print("\n🔍 Test Information:")
        print(f"  Total tasks: {report['test_info']['total_tasks']}")
        print(f"  Duration: {report['test_info']['duration']:.2f}s")
        print(f"  Start: {report['test_info']['start_time']}")
        print(f"  End: {report['test_info']['end_time']}")

        print("\n📤 Submission Metrics:")
        print(f"  Tasks submitted: {report['submission']['submitted']}")
        print(f"  Submission time: {report['submission']['submission_time']:.2f}s")
        print(f"  Submission rate: {report['submission']['submission_rate']:.2f} tasks/sec")

        print("\n✅ Execution Metrics:")
        print(f"  Completed: {report['execution']['completed']}")
        print(f"  Failed: {report['execution']['failed']}")
        print(f"  Pending: {report['execution']['pending']}")
        print(f"  Success rate: {report['execution']['success_rate']:.2f}%")

        print("\n⚡ Performance Metrics:")
        print(f"  Throughput: {report['performance']['throughput']:.2f} tasks/sec")
        print(f"  Avg execution time: {report['performance']['avg_execution_time']:.2f}s")
        print(f"  Median execution time: {report['performance']['median_execution_time']:.2f}s")
        print(f"  Min execution time: {report['performance']['min_execution_time']:.2f}s")
        print(f"  Max execution time: {report['performance']['max_execution_time']:.2f}s")
        print(f"  Std deviation: {report['performance']['std_execution_time']:.2f}s")

        print("\n📊 Queue Distribution:")
        for queue, count in report['queue_distribution'].items():
            percentage = (count / report['submission']['submitted'] * 100) if report['submission']['submitted'] > 0 else 0
            print(f"  {queue}: {count} ({percentage:.1f}%)")

        print("\n👷 Worker Information:")
        print(f"  Initial workers: {report['workers']['initial_count']}")
        print(f"  Final workers: {report['workers']['final_count']}")
        print(f"  Initial active tasks: {report['workers']['initial_active_tasks']}")
        print(f"  Final active tasks: {report['workers']['final_active_tasks']}")

        # Performance assessment
        print("\n🎯 Performance Assessment:")
        if report['performance']['throughput'] > 50:
            print("  ✅ EXCELLENT - High throughput")
        elif report['performance']['throughput'] > 20:
            print("  ✅ GOOD - Acceptable throughput")
        else:
            print("  ⚠️  LOW - Consider scaling workers")

        if report['execution']['success_rate'] > 95:
            print("  ✅ EXCELLENT - High success rate")
        elif report['execution']['success_rate'] > 80:
            print("  ⚠️  MODERATE - Some failures detected")
        else:
            print("  ❌ POOR - High failure rate")

        print("\n" + "=" * 70)

    def save_report(self, report: Dict, filename: str = None):
        """Save report to JSON file"""
        if filename is None:
            timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
            filename = f'load_test_report_{timestamp}.json'

        with open(filename, 'w') as f:
            json.dump(report, f, indent=2)

        print(f"\n💾 Report saved to: {filename}")


def main():
    """Main entry point for load testing"""
    parser = argparse.ArgumentParser(description='Load test for distributed task queue')
    parser.add_argument('--tasks', type=int, default=1000, help='Number of tasks to submit (default: 1000)')
    parser.add_argument('--workers', type=int, default=4, help='Expected number of workers (default: 4)')
    parser.add_argument('--method', choices=['celery', 'api'], default='celery', help='Submission method (default: celery)')
    parser.add_argument('--report', action='store_true', help='Save detailed report to JSON file')

    args = parser.parse_args()

    # Create load tester
    tester = LoadTester(num_tasks=args.tasks, num_workers=args.workers)

    # Run load test
    try:
        report = tester.run_load_test(method=args.method)

        # Print report
        tester.print_report(report)

        # Save report if requested
        if args.report:
            tester.save_report(report)

        # Exit with success
        sys.exit(0)

    except KeyboardInterrupt:
        print("\n\n⚠️  Load test interrupted by user")
        sys.exit(1)
    except Exception as e:
        print(f"\n\n❌ Load test failed: {e}")
        import traceback
        traceback.print_exc()
        sys.exit(1)


if __name__ == '__main__':
    main()
