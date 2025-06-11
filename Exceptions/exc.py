class UploadError(Exception):
    """Excepción personalizada para errores de subida de archivos."""
    def __init__(self, mensaje="Error al subir el archivo"):
        super().__init__(mensaje)