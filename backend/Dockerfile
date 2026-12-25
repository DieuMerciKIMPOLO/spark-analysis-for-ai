FROM python:3.12-slim
WORKDIR /app
COPY pyproject.toml ./
COPY app ./app
RUN pip install --no-cache-dir .
ENV PYTHONUNBUFFERED=1
RUN useradd --uid 1001 --create-home backend && chown -R 1001 /app
# Répertoire de données : créé dès l'image avec le bon propriétaire
# (un volume nommé neuf en hérite à sa création). Le conteneur démarre
# en root uniquement pour l'entrypoint, qui corrige la propriété des
# volumes créés avant ce correctif puis bascule sur l'UID 1001 :
# l'application ne tourne jamais en root (pas de USER ici, c'est
# l'entrypoint qui fait la bascule).
RUN mkdir -p /data && chown 1001:1001 /data
COPY entrypoint.sh /entrypoint.sh
RUN chmod +x /entrypoint.sh
ENTRYPOINT ["sh", "/entrypoint.sh"]
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
