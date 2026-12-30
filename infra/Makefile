KUBECONFIG := $(CURDIR)/.state/kubeconfig.yaml
export KUBECONFIG

.PHONY: up vms inventory provision status storage storage-forward halt
up: vms provision
vms:
	vagrant up --provider=virtualbox
inventory:
	python3 inventory.py
provision: inventory
	ANSIBLE_CONFIG=ansible/ansible.cfg ansible-playbook -i .state/inventory.ini ansible/provision.yml
status:
	vagrant status
	kubectl get nodes -o wide
	kubectl get pods -A -o wide
halt:
	vagrant halt

storage:
	python3 deploy_storage.py --env-file ../.env
storage-forward:
	python3 forward_storage.py
