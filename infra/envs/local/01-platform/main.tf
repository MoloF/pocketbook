# First layer of the full stand: the platform the other layers are installed
# into. So far it is the cluster alone; the operators and their CRDs join it
# in RM-0011.
module "cluster" {
  source = "../../../modules/cluster"

  name              = var.cluster_name
  node_image_tag    = var.node_image_tag
  node_image_digest = var.node_image_digest

  # Next to this configuration and not in the home directory: the kubeconfig
  # of the owner stays as it is. git does not track the file.
  kubeconfig_path = abspath("${path.root}/kubeconfig")
}
