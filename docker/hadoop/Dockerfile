# HDFS: imagen oficial de Apache Hadoop con un directorio de datos propiedad del usuario hadoop,
# para que los volúmenes con nombre hereden los permisos correctos.
FROM apache/hadoop:3.4.2
RUN sudo mkdir -p /hadoop/dfs && sudo chown -R hadoop:users /hadoop
