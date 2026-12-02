project('dsc', 'c', default_options: ['c_std=c23', 'warning_level=3'])

executable('scheduler', 'scheduler.c', 'common.c')
executable('client', 'client.c', 'common.c')
executable('worker',
  'worker/worker/worker.c', 'common.c',
  'worker/common/log.c', 'worker/common/job.c',
  'worker/worker/sandbox.c', 'worker/worker/telemetry.c',
  'worker/worker/diagnosis.c', 'worker/worker/job_runner.c',
  include_directories: include_directories('worker/common', 'worker/worker'),
  dependencies: dependency('threads'),
  override_options: ['c_std=gnu23'])
