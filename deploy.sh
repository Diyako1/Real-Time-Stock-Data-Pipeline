#!/bin/bash

# Stock Market Analytics Platform Deployment Script
# Automated deployment and initialization of the real-time data pipeline

set -e  # Exit on any error

echo "🚀 Starting Stock Market Analytics Platform Deployment..."

# Color codes for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

# Function to print colored output
print_status() {
    echo -e "${BLUE}[INFO]${NC} $1"
}

print_success() {
    echo -e "${GREEN}[SUCCESS]${NC} $1"
}

print_warning() {
    echo -e "${YELLOW}[WARNING]${NC} $1"
}

print_error() {
    echo -e "${RED}[ERROR]${NC} $1"
}

# Check if Docker is running
check_docker() {
    print_status "Checking Docker installation..."
    if ! command -v docker &> /dev/null; then
        print_error "Docker is not installed. Please install Docker and try again."
        exit 1
    fi
    
    if ! docker info &> /dev/null; then
        print_error "Docker is not running. Please start Docker and try again."
        exit 1
    fi
    
    print_success "Docker is running"
}

# Check if configuration file exists
check_config() {
    print_status "Checking configuration..."
    if [ ! -f "config.env" ]; then
        print_warning "Configuration file not found. Creating from template..."
        cp config.env.template config.env
        print_warning "Please edit config.env with your actual credentials before proceeding."
        print_warning "Press Enter to continue after updating the configuration..."
        read
    fi
    print_success "Configuration file found"
}

# Deploy infrastructure
deploy_infrastructure() {
    print_status "Deploying infrastructure with Docker Compose..."
    
    # Pull latest images
    docker-compose pull
    
    # Start services
    docker-compose up -d
    
    print_success "Infrastructure deployed successfully"
}

# Initialize Airflow
initialize_airflow() {
    print_status "Initializing Airflow..."
    
    # Wait for services to be ready
    sleep 30
    
    # Initialize Airflow database
    docker-compose exec -T airflow-scheduler airflow db init
    
    # Create admin user
    docker-compose exec -T airflow-webserver airflow users create \
        --username admin \
        --firstname Admin \
        --lastname User \
        --role Admin \
        --email admin@example.com \
        --password admin123
    
    print_success "Airflow initialized successfully"
}

# Verify deployment
verify_deployment() {
    print_status "Verifying deployment..."
    
    # Check if all services are running
    services=("kafka" "zookeeper" "minio" "airflow-webserver" "airflow-scheduler" "postgres")
    
    for service in "${services[@]}"; do
        if docker-compose ps | grep -q "$service.*Up"; then
            print_success "$service is running"
        else
            print_error "$service is not running"
            return 1
        fi
    done
    
    print_success "All services are running successfully"
}

# Display access information
show_access_info() {
    echo ""
    echo "🎉 Deployment completed successfully!"
    echo ""
    echo "📊 Access Information:"
    echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
    echo "🌐 Airflow Web UI:     http://localhost:8080 (admin/admin123)"
    echo "📈 Kafka Monitor:      http://localhost:9000"
    echo "🗄️  MinIO Console:      http://localhost:9001 (admin/password123)"
    echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
    echo ""
    echo "🚀 Next Steps:"
    echo "1. Update config.env with your Snowflake and Finnhub credentials"
    echo "2. Start the data producer: python producer/producer.py"
    echo "3. Monitor the pipeline in Airflow UI"
    echo "4. Connect Power BI to your Snowflake gold layer tables"
    echo ""
}

# Main deployment flow
main() {
    check_docker
    check_config
    deploy_infrastructure
    initialize_airflow
    verify_deployment
    show_access_info
}

# Handle script interruption
trap 'print_error "Deployment interrupted"; exit 1' INT

# Run main function
main
