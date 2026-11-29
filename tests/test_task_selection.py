"""Local task selection stays offline: Docker and pi are controlled doubles."""
import json
import threading
import urllib.error
import urllib.request
from http.server import ThreadingHTTPServer
from pathlib import Path
from unittest.mock import Mock

import pytest
import yaml

from pipeline.config import Config
from pipeline.runner import Runner, RunnerError
from pipeline.server import Api, make_handler
from pipeline.task import TaskError, load_task


@pytest.fixture
def cfg(tmp_path):
    tasks = tmp_path / 'tasks'
    for task_id in ('my-flask-app', 'other-task'):
        root = tasks / task_id
        (root / 'dist').mkdir(parents=True)
        (root / 'dist/README.txt').write_text(task_id)
        (root / 'task.yaml').write_text(yaml.safe_dump({
            'id': task_id, 'version': 'v1', 'prompt': f'Solve {task_id}',
            'agent_files': ['README.txt'],
            'service': {'hostname': task_id, 'port': 8080},
        }))
    return Config('p', 'm', runs_dir=tmp_path / 'runs', tasks_dir=tasks)


@pytest.mark.parametrize('task_id', [None, 1, [], {}, '', '.', '..', '../other-task',
                                    '/tmp/task', 'nested/task', r'nested\task', 'bad\0id'])
def test_loader_rejects_invalid_id(cfg, task_id):
    with pytest.raises(TaskError, match='invalid task id'):
        load_task(task_id, cfg.tasks_dir)


def test_loader_rejects_symlink_escape(cfg, tmp_path):
    outside = tmp_path / 'outside'
    outside.mkdir()
    (outside / 'task.yaml').write_text('id: escape\nversion: v1\n')
    (cfg.tasks_dir / 'escape').symlink_to(outside, target_is_directory=True)
    with pytest.raises(TaskError, match='escapes tasks directory'):
        load_task('escape', cfg.tasks_dir)


@pytest.mark.parametrize('options', [
    {'task_id': 'missing'}, {'task_id': '../other-task'}, {'task_id': None},
    {'task_id': 'other-task', 'remote': {'url': 'http://task.duckerz.ru:21023'}},
])
def test_invalid_selection_creates_no_run(cfg, options):
    runner = Runner(cfg)
    with pytest.raises(RunnerError):
        runner.start(options)
    assert list(cfg.runs_dir.iterdir()) == []
    assert not runner._threads
    assert not runner._busy


@pytest.mark.parametrize('options,task_id', [({}, 'my-flask-app'),
                                            ({'task_id': 'other-task'}, 'other-task')])
def test_api_selection_reaches_package_and_reevaluation(cfg, monkeypatch, options, task_id):
    import pipeline.runner as module
    runner = Runner(cfg)
    sandbox = Mock(tools_image='tools', tools_image_id='tools-id', network='network')
    sandbox.cleanup.return_value = []
    sandbox.snapshot_submission.return_value = {
        'present': False, 'files': [], 'violations': [], 'health': 'ok',
    }
    gateway = Mock(url='gateway', token='token', submitted=threading.Event())
    session = Mock(saw_tool_call=True)
    session.prompt.return_value = {'success': True, 'data': {'disposition': 'queued'}}
    session.wait_settled.return_value = 'settled'
    monkeypatch.setattr(module, 'Sandbox', lambda *a: sandbox)
    monkeypatch.setattr(module, 'Gateway', lambda *a: gateway)
    monkeypatch.setattr(module, 'PiSession', lambda *a, **kw: session)
    monkeypatch.setattr(module, '_tool_version', lambda *a: 'test')
    for name in ('start_service', 'check_ready', 'remove_container', 'remove_image'):
        monkeypatch.setattr(module.docker, name, Mock())
    monkeypatch.setattr(module.docker, 'build_task_image', Mock(return_value='task-image'))
    evaluator = Mock(return_value={})
    monkeypatch.setattr(runner, '_evaluate_package', evaluator)
    status, started = Api(runner).post('/runs', {**options, 'model': 'chosen-model'})
    assert status == 202
    with runner._idle:
        assert runner._idle.wait_for(lambda: not runner._busy, 3)
    run_id = started['run_id']
    root = cfg.runs_dir / run_id
    assert runner.state(run_id)['status'] == 'done'
    passport = json.loads((root / 'passport.json').read_text())
    assert passport['task']['id'] == task_id
    assert passport['agent']['model'] == 'chosen-model'
    assert f'Solve {task_id}' in (root / 'instructions.txt').read_text()
    assert (root / 'author_materials/README.txt').read_text() == task_id
    assert evaluator.call_args.args[2].id == task_id
    assert cfg.model == 'm'
    runner.reassess(run_id)
    assert evaluator.call_args.args[2].id == task_id
    assert evaluator.call_count == 2
    session.prompt.assert_called_once()
    runner.shutdown()


def test_http_rejects_unknown_task_without_starting(cfg):
    runner = Runner(cfg)
    server = ThreadingHTTPServer(('127.0.0.1', 0), make_handler(Api(runner)))
    thread = threading.Thread(target=server.serve_forever)
    thread.start()
    try:
        request = urllib.request.Request(
            f'http://127.0.0.1:{server.server_port}/runs',
            data=json.dumps({'task_id': 'missing'}).encode(),
            headers={'Content-Type': 'application/json'}, method='POST')
        with pytest.raises(urllib.error.HTTPError) as caught:
            urllib.request.urlopen(request, timeout=3)
        assert caught.value.code == 409
        assert 'unknown task' in json.load(caught.value)['error']
        assert list(cfg.runs_dir.iterdir()) == []
    finally:
        server.shutdown()
        server.server_close()
        thread.join(3)
        runner.shutdown()


def test_notebook_passes_selected_task():
    notebook = json.loads((Path(__file__).resolve().parents[1]
                           / 'notebooks/evaluator-pipeline.ipynb').read_text())
    cell = next(''.join(cell['source']) for cell in notebook['cells']
                if cell['cell_type'] == 'code' and "started = api('/runs'" in ''.join(cell['source']))
    api = Mock(return_value={'run_id': 'r1'})
    exec(cell.replace("TASK_ID = 'my-flask-app'", "TASK_ID = 'other-task'"), {'api': api})
    api.assert_called_once_with('/runs', 'POST', {'task_id': 'other-task'})
