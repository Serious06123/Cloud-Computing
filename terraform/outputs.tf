output "vm_edge_public_ip" {
  description = "Public IP cua VM-1 Edge (MQTT HCM :1883, HN :1884, HAProxy :1880, Stats :8404)"
  value       = azurerm_public_ip.pip_edge.ip_address
}

output "vm_edge_private_ip" {
  description = "Private IP noi bo VNet cua VM-1 Edge de Bridge tren VM-2 ket noi"
  value       = azurerm_network_interface.nic_edge.private_ip_address
}

output "vm_core_public_ip" {
  description = "Public IP cua VM-2 Core (Kafka UI :8080, Web Lab :8090)"
  value       = azurerm_public_ip.pip_core.ip_address
}

output "vm_core_private_ip" {
  description = "Private IP noi bo VNet cua VM-2 Core"
  value       = azurerm_network_interface.nic_core.private_ip_address
}
