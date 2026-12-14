# ==============================================================================
# Infrastructure as Code (Terraform) cho kien truc 2 VM IoT Cold-Chain MQTT + Kafka HA
# - VNet: vnet-japaneast-1 (10.0.0.0/16)
# - Subnet 1 (Edge Tier): snet-edge (10.0.1.0/24) -> VM-1 (2 Mosquitto Broker + HAProxy)
# - Subnet 2 (Core Tier): snet-core (10.0.2.0/24) -> VM-2 (3 Kafka KRaft HA + Bridge + Web Lab)
# - Bao mat: Kafka (9092-9094) DONG KIN khoi Internet; giao tiep Edge<->Core qua Private IP VNet
# - Toi uu chi phi: Auto-shutdown tu dong moi ngay luc 23:00 (UTC+7)
# ==============================================================================

resource "azurerm_resource_group" "rg" {
  name     = var.resource_group_name
  location = var.location

  tags = {
    project = "COMP1313-IoT-MQTT-Kafka"
    owner   = "49.01.104.079-PhangAnhKy"
  }
}

resource "azurerm_virtual_network" "vnet" {
  name                = "vnet-japaneast-1"
  address_space       = ["10.0.0.0/16"]
  location            = azurerm_resource_group.rg.location
  resource_group_name = azurerm_resource_group.rg.name
}

resource "azurerm_subnet" "edge" {
  name                 = "snet-edge"
  resource_group_name  = azurerm_resource_group.rg.name
  virtual_network_name = azurerm_virtual_network.vnet.name
  address_prefixes     = ["10.0.1.0/24"]
}

resource "azurerm_subnet" "core" {
  name                 = "snet-core"
  resource_group_name  = azurerm_resource_group.rg.name
  virtual_network_name = azurerm_virtual_network.vnet.name
  address_prefixes     = ["10.0.2.0/24"]
}

# --- NSG cho VM-1 (Edge Tier: MQTT 1880/1883/1884 + HAProxy Stats 8404) ---
resource "azurerm_network_security_group" "nsg_edge" {
  name                = "nsg-edge-mqtt"
  location            = azurerm_resource_group.rg.location
  resource_group_name = azurerm_resource_group.rg.name

  security_rule {
    name                       = "Allow-SSH"
    priority                   = 100
    direction                  = "Inbound"
    access                     = "Allow"
    protocol                   = "Tcp"
    source_port_range          = "*"
    destination_port_range     = "22"
    source_address_prefix      = var.allowed_ssh_cidr
    destination_address_prefix = "*"
  }

  security_rule {
    name                       = "Allow-MQTTS-TLS-Branch-IPs"
    priority                   = 310
    direction                  = "Inbound"
    access                     = "Allow"
    protocol                   = "Tcp"
    source_port_range          = "*"
    destination_port_ranges    = ["8883", "1880", "1883", "1884"]
    source_address_prefixes    = var.allowed_branch_cidrs
    destination_address_prefix = "*"
  }

  security_rule {
    name                       = "Allow-HAProxy-Stats-Admin"
    priority                   = 320
    direction                  = "Inbound"
    access                     = "Allow"
    protocol                   = "Tcp"
    source_port_range          = "*"
    destination_port_range     = "8404"
    source_address_prefix      = var.allowed_ssh_cidr
    destination_address_prefix = "*"
  }
}

# --- NSG cho VM-2 (Core Tier: Mo 8080/8090 quan sat; KHOA KIN Kafka 9092-9094 khoi Internet) ---
resource "azurerm_network_security_group" "nsg_core" {
  name                = "nsg-core-kafka"
  location            = azurerm_resource_group.rg.location
  resource_group_name = azurerm_resource_group.rg.name

  security_rule {
    name                       = "Allow-SSH"
    priority                   = 100
    direction                  = "Inbound"
    access                     = "Allow"
    protocol                   = "Tcp"
    source_port_range          = "*"
    destination_port_range     = "22"
    source_address_prefix      = var.allowed_ssh_cidr
    destination_address_prefix = "*"
  }

  security_rule {
    name                       = "Allow-KafkaUI-EnterprisePortal"
    priority                   = 310
    direction                  = "Inbound"
    access                     = "Allow"
    protocol                   = "Tcp"
    source_port_range          = "*"
    destination_port_ranges    = ["8080", "8090"]
    source_address_prefix      = "*"
    destination_address_prefix = "*"
  }

  security_rule {
    name                       = "Deny-Kafka-Postgres-From-Internet"
    priority                   = 400
    direction                  = "Inbound"
    access                     = "Deny"
    protocol                   = "Tcp"
    source_port_range          = "*"
    destination_port_ranges    = ["5432", "9092", "9093", "9094", "29092", "29093"]
    source_address_prefix      = "Internet"
    destination_address_prefix = "*"
  }
}

# --- Public IP & NIC cho VM-1 (Edge) ---
resource "azurerm_public_ip" "pip_edge" {
  name                = "pip-edge-mqtt"
  location            = azurerm_resource_group.rg.location
  resource_group_name = azurerm_resource_group.rg.name
  allocation_method   = "Static"
  sku                 = "Standard"
}

resource "azurerm_network_interface" "nic_edge" {
  name                = "nic-edge-mqtt"
  location            = azurerm_resource_group.rg.location
  resource_group_name = azurerm_resource_group.rg.name

  ip_configuration {
    name                          = "internal"
    subnet_id                     = azurerm_subnet.edge.id
    private_ip_address_allocation = "Static"
    private_ip_address            = "10.0.1.10"
    public_ip_address_id          = azurerm_public_ip.pip_edge.id
  }
}

resource "azurerm_network_interface_security_group_association" "edge_nsg_assoc" {
  network_interface_id      = azurerm_network_interface.nic_edge.id
  network_security_group_id = azurerm_network_security_group.nsg_edge.id
}

# --- Public IP & NIC cho VM-2 (Core Kafka HA) ---
resource "azurerm_public_ip" "pip_core" {
  name                = "pip-core-kafka"
  location            = azurerm_resource_group.rg.location
  resource_group_name = azurerm_resource_group.rg.name
  allocation_method   = "Static"
  sku                 = "Standard"
}

resource "azurerm_network_interface" "nic_core" {
  name                = "nic-core-kafka"
  location            = azurerm_resource_group.rg.location
  resource_group_name = azurerm_resource_group.rg.name

  ip_configuration {
    name                          = "internal"
    subnet_id                     = azurerm_subnet.core.id
    private_ip_address_allocation = "Static"
    private_ip_address            = "10.0.2.10"
    public_ip_address_id          = azurerm_public_ip.pip_core.id
  }
}

resource "azurerm_network_interface_security_group_association" "core_nsg_assoc" {
  network_interface_id      = azurerm_network_interface.nic_core.id
  network_security_group_id = azurerm_network_security_group.nsg_core.id
}

# --- VM-1: Edge MQTT Brokers + HAProxy ---
resource "azurerm_linux_virtual_machine" "vm_edge" {
  name                            = "vm-edge-mqtt"
  resource_group_name             = azurerm_resource_group.rg.name
  location                        = azurerm_resource_group.rg.location
  size                            = var.vm_size
  admin_username                  = var.admin_username
  disable_password_authentication = true
  network_interface_ids           = [azurerm_network_interface.nic_edge.id]

  admin_ssh_key {
    username   = var.admin_username
    public_key = file(var.ssh_public_key_path)
  }

  os_disk {
    caching              = "ReadWrite"
    storage_account_type = "StandardSSD_LRS"
  }

  source_image_reference {
    publisher = "Canonical"
    offer     = "ubuntu-24_04-lts"
    sku       = "server"
    version   = "latest"
  }
}

# --- VM-2: Core Apache Kafka 3-Broker HA + Bridge + Consumer ---
resource "azurerm_linux_virtual_machine" "vm_core" {
  name                            = "vm-iot-mqtt-kafka"
  resource_group_name             = azurerm_resource_group.rg.name
  location                        = azurerm_resource_group.rg.location
  size                            = var.vm_size
  admin_username                  = var.admin_username
  disable_password_authentication = true
  network_interface_ids           = [azurerm_network_interface.nic_core.id]

  admin_ssh_key {
    username   = var.admin_username
    public_key = file(var.ssh_public_key_path)
  }

  os_disk {
    caching              = "ReadWrite"
    storage_account_type = "StandardSSD_LRS"
  }

  source_image_reference {
    publisher = "Canonical"
    offer     = "ubuntu-24_04-lts"
    sku       = "server"
    version   = "latest"
  }
}

# --- Auto-shutdown tu dong moi ngay de toi uu chi phi Azure ---
resource "azurerm_dev_test_global_vm_shutdown_schedule" "shutdown_edge" {
  virtual_machine_id    = azurerm_linux_virtual_machine.vm_edge.id
  location              = azurerm_resource_group.rg.location
  enabled               = true
  daily_recurrence_time = var.auto_shutdown_time
  timezone              = "SE Asia Standard Time"

  notification_settings {
    enabled = false
  }
}

resource "azurerm_dev_test_global_vm_shutdown_schedule" "shutdown_core" {
  virtual_machine_id    = azurerm_linux_virtual_machine.vm_core.id
  location              = azurerm_resource_group.rg.location
  enabled               = true
  daily_recurrence_time = var.auto_shutdown_time
  timezone              = "SE Asia Standard Time"

  notification_settings {
    enabled = false
  }
}
