#!/bin/bash
# sets up a fresh cloudlab experiment for the thesis tests.
# run it ON node0, after logging in with agent forwarding (ssh -A) so
# node0 can reach node1. usage: bash cloudlab_setup.sh [delay]
# example: bash cloudlab_setup.sh 10ms
# node0 = client, node1 = the one eiger server.
# NOT TESTED on a fresh experiment yet, if a step fails read the message.

# stop at the first error so we do not keep going on a broken step
set -e

# how much network delay to add on node0 (default 10ms)
DELAY=${1:-10ms}
# where the code comes from
REPO=https://github.com/co8802/Causal-Consistency-Thesis.git
BRANCH=eiger-work
# the maven helper jar the old build needs (the old http link is dead)
MVN=https://repo1.maven.org/maven2/org/apache/maven/maven-ant-tasks/2.1.3/maven-ant-tasks-2.1.3.jar

echo "== step 1: find node1's lab network address"
# the address that starts with 10. is the experiment network
SERVER_IP=$(ssh -o StrictHostKeyChecking=no node1 hostname -I \
  | tr ' ' '\n' | grep '^10\.' | head -1)
if [ -z "$SERVER_IP" ]; then
  echo "could not reach node1. did you log in with ssh -A ?"
  exit 1
fi
echo "server ip = $SERVER_IP"

echo "== step 2: install java and ant on both nodes (a few minutes)"
# the install line, no questions asked
INSTALL="sudo apt-get update -y -q && \
sudo DEBIAN_FRONTEND=noninteractive apt-get install -y -q openjdk-11-jdk ant"
# node1 in the background so both install at the same time
ssh node1 "$INSTALL" > /tmp/node1_install.log 2>&1 &
NODE1_PID=$!
bash -c "$INSTALL" > /tmp/node0_install.log 2>&1
# wait for node1 and stop if its install failed
wait $NODE1_PID || { echo "node1 install failed, see /tmp/node1_install.log"; exit 1; }

echo "== step 3: get the code and build it on node0"
cd ~
# only clone if it is not there already
[ -d eiger ] || git clone -q -b $BRANCH $REPO eiger
cd ~/eiger
mkdir -p build
curl -sL -o build/maven-ant-tasks-2.1.3.jar $MVN
# the repo config has mac paths in it, point them at this machine
sed -i "s#/Users/charlesagengo/Desktop#$HOME#" conf/cassandra_BASE.yaml
# java 11 needs a bigger thread stack than the 2012 setting
sed -i 's/-Xss[0-9]*k/-Xss256k/' conf/cassandra-env.sh
ant -q
# the stress tool is what creates the test keyspace
(cd tools/stress && ant -q)

echo "== step 4: copy everything to node1"
rsync -a ~/eiger/ node1:~/eiger/

echo "== step 5: write node1's config and start the server"
# runs on node1, the server ip is passed in as an argument
ssh node1 bash -s -- "$SERVER_IP" <<'REMOTE'
set -e
IP=$1
cd ~/eiger
# folders eiger writes its data into
mkdir -p cassandra_var/{data,commitlog,saved_caches}/0 cassandra_var/stdout
# fill in the template: one node, token 0, itself as the seed
sed -e 's/INITIAL_TOKEN/0/' -e "s/SEEDS/$IP/" \
    -e "s/LISTEN_ADDRESS/$IP/" -e "s/RPC_ADDRESS/$IP/" \
    -e 's/NODE_NUM/0/' conf/cassandra_BASE.yaml > conf/node1.yaml
sed 's#LOG_FILE#cassandra_var/system.log#' \
    conf/log4j-server_BASE.properties > conf/log4j-node1.properties
# tells eiger this node is in datacenter 0
echo "$IP=DC0:RAC1" > conf/cassandra-topology.properties
# stop an old server if there is one, then start fresh
pkill -f CassandraDaemon || true
sleep 3
nohup bin/cassandra -Dcassandra.config=node1.yaml \
  -Dcom.sun.management.jmxremote.port=7199 \
  -Dlog4j.configuration=log4j-node1.properties \
  > cassandra_var/stdout/node1.out 2>&1 < /dev/null
REMOTE

echo "== step 6: wait for the server to listen on port 9160"
UP=0
for i in $(seq 1 60); do
  if ssh node1 "ss -ltn | grep -q 9160"; then UP=1; break; fi
  sleep 2
done
if [ $UP -eq 0 ]; then
  echo "server did not start, look at ~/eiger/cassandra_var/stdout/node1.out on node1"
  exit 1
fi

echo "== step 7: create the test keyspace"
~/eiger/tools/stress/bin/stress --nodes=$SERVER_IP --just-create-keyspace \
  --replication-strategy=NetworkTopologyStrategy --strategy-properties=DC0:1

echo "== step 8: compile the test programs"
cp ~/eiger/thesis_scripts/Remote*.java ~/eiger/
javac -cp "build/classes/main:build/classes/thrift:lib/*:build/lib/jars/*" Remote*.java

echo "== step 9: add $DELAY of network delay on node0"
# the network card on the 10.10.1.x network
IF=$(ip -br addr | awk '/10\.10\.1\./{print $1}' | head -1)
# replace works whether or not a delay is already set
sudo tc qdisc replace dev $IF root netem delay $DELAY
ping -c 2 $SERVER_IP | tail -2

echo
echo "all set. server = $SERVER_IP, delay = $DELAY"
echo "run a test from ~/eiger, for example:"
echo "java -cp \".:build/classes/main:build/classes/thrift:lib/*:build/lib/jars/*\" RemoteOrdered $SERVER_IP ~/ordered.csv ordered"
