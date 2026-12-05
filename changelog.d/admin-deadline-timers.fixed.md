The admin status and explain reads no longer race with the server
reusing their request when a peer query runs into its deadline. The
race detector reported it under load while the cluster status view was
being read.
