#!/bin/sh
# Run by atmoz/sftp at start-up (/etc/sftp.d/). Docker creates the named upload volumes owned by
# root; each counterparty must own its own upload folder to write there. tessera_ingest reads them
# through read-only mounts (files are written world-readable, umask 022).
chown 1001:100 /home/pb_alpha/upload
chown 1002:100 /home/cust_bharat/upload
