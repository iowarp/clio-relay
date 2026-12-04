"""The site layer: everything relay does on a cluster, once, for every adapter.

The scheduler rules, the job record, status, signals, describe, install and exec
live here (:mod:`clio_relay.site.jobs`). An adapter only reaches the site's login
node and hands this layer a shell there (:mod:`clio_relay.site.shell`): the
``ssh`` adapter its ssh connection, the worker its own login node.
"""
