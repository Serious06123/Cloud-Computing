variable "resource_group_name" {
  description = "Ten Resource Group tren Microsoft Azure"
  type        = string
  default     = "rg-iot-mqtt-kafka"
}

variable "location" {
  description = "Azure Region duoc cap phep cho goi Azure for Students"
  type        = string
  default     = "japaneast"
}

variable "vm_size" {
  description = "Kich thuoc may ao Azure (2 vCPU, 4 GiB RAM)"
  type        = string
  default     = "Standard_B2als_v2"
}

variable "admin_username" {
  description = "Tai khoan non-root quan tri SSH"
  type        = string
  default     = "serious"
}

variable "ssh_public_key_path" {
  description = "Duong dan toi khoa cong khai SSH (.pub) de dang nhap khong dung mat khau"
  type        = string
  default     = "~/.ssh/id_rsa.pub"
}

variable "allowed_ssh_cidr" {
  description = "Dai IP duoc phep SSH (khuyen nghi gioi han IP ca nhan /32)"
  type        = string
  default     = "*"
}

variable "allowed_branch_cidrs" {
  description = "Danh sach dai IP tinh cua cac chi nhanh kho lanh (HCM, HN) & VM-2 Core duoc phep vao MQTTS :8883"
  type        = list(string)
  default     = ["40.81.201.84/32"]
}

variable "auto_shutdown_time" {
  description = "Gio tu tat may moi ngay (HHMM, mui gio UTC+7) de toi uu chi phi"
  type        = string
  default     = "2300"
}
