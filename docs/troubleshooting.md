# Troubleshooting

* Check prerequisites and available memory and disk before starting.
* Read the relevant command output and service logs; avoid posting private logs.
* If a port is occupied, stop the conflicting process or change the loopback
  port in your local copy and client arguments. Never bind a lab service to a
  public interface.
* Run unit tests with `python -m unittest discover -s tests -v`.
* If the service has never been started successfully, integration results
  remain unverified; unit tests cannot substitute for a service test.
