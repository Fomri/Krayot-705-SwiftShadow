# Middlemen Network Example
### The Middlemen Virtual Network will require us to use 3rd party platforms (besides Python), these are this platfroms:
## Platforms:
### Docker Desktop - 
We will use ***Docker Desktop*** with **Docker Bridge** which is Linux Bridge (see [WSL](#wsl-windows-subsystem-for-linux--)) feature to make the **Virtual Middlemen Network** which will act like a real router/cellular network.
After we will make a standing **Virtual Network** we will make few containers (which are few **Entities**) and connect them to the **Virtual Entities** wer'e creating later (see [Python](#python--)), this Virtual Entities will be the Middlemen and to each container will be a <a id="veth-pair"></a>Veth Pair which will be their **Virtual Ethernet Cables** to the Virtual Network.
### WSL (Windows Subsystem for Linux) -
We will use the ***Windows Subsystem for Linux*** for cancelling the need to use Linux OS to create the Bridge, [Docker Desktop](#docker-desktop--) requires Linux system for implementing their **Bridge** services.
 **WSL** works basically like a Virtual Machine, but without load the system itself, it just implement the ***Linux*** system commands to the Windows Terminal and adding a ***Subsystem*** to Windows and let Linux and Windows work **Side By Side**, letting Windows users to use the Linux system commands and removing the need for a whole Linux system for using [Docker](#docker-desktop--) Services.
### Python -
We Will use ***Python*** for make the **Virtual Entities** that will be treated as the Containers of the Virtual Network (the network entities, see [Docker Bridge](#docker-desktop--)), they will be connected to the Containers with [Veth Pairs](#veth-pair).
They will can forward UDP Packets between each other using the **Virtual Network**.

## Image:
![Example Image](/Examples/images/Middlemen_Network.jpg "This is a image example of the network.")
**Linux Bridge will be used from [WSL](#wsl-windows-subsystem-for-linux--) and not from a full Linux system (not from any Virtual Machine or laptop with Ubuntu os or any Linux operating system).**

